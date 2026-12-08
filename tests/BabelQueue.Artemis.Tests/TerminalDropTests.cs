using System.Diagnostics;
using System.Text;
using Amqp;
using Amqp.Framing;
using BabelQueue;
using BabelQueue.Artemis;
using Moq;
using Xunit;

namespace BabelQueue.Artemis.Tests;

/// <summary>
/// ADR-0044: with no <c>DeadLetterSender</c> every terminal drop is accepted and logged exactly once (<c>reason</c>,
/// <c>meta_id</c>, <c>trace_id</c>, <c>queue</c>, <c>attempts</c>); the <c>dead_letter</c> strategy never writes while
/// the DLQ is off. A <c>fail</c> unknown URN is left to the broker and is not a terminal drop.
/// </summary>
public sealed class TerminalDropTests
{
    private const string Urn = "urn:babel:orders:created";
    private const string DropMarker = "terminal drop";

    /// <summary>Captures <see cref="Trace"/> warnings that carry <paramref name="filter"/> (other tests trace in parallel).</summary>
    private sealed class TraceCapture : TraceListener
    {
        private readonly string _filter;
        private readonly object _gate = new();
        private readonly List<string> _messages = new();

        public TraceCapture(string filter)
        {
            _filter = filter;
            System.Diagnostics.Trace.Listeners.Add(this);
        }

        public IReadOnlyList<string> Messages
        {
            get { lock (_gate) { return _messages.ToList(); } }
        }

        public override void Write(string? message) => WriteLine(message);

        public override void WriteLine(string? message)
        {
            if (message is not null && message.Contains(_filter, StringComparison.Ordinal) && message.Contains(DropMarker, StringComparison.Ordinal))
            {
                lock (_gate) { _messages.Add(message); }
            }
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                System.Diagnostics.Trace.Listeners.Remove(this);
            }

            base.Dispose(disposing);
        }
    }

    /// <summary>Throws for the records of one test only (<paramref name="filter"/>), so parallel tests are not disturbed.</summary>
    private sealed class ThrowingListener : TraceListener
    {
        private readonly string _filter;

        public ThrowingListener(string filter)
        {
            _filter = filter;
            System.Diagnostics.Trace.Listeners.Add(this);
        }

        public override void Write(string? message)
        {
        }

        public override void WriteLine(string? message)
        {
            if (message is not null && message.Contains(_filter, StringComparison.Ordinal) && message.Contains(DropMarker, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("listener");
            }
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                System.Diagnostics.Trace.Listeners.Remove(this);
            }

            base.Dispose(disposing);
        }
    }

    private static Envelope Envelope(int attempts) =>
        EnvelopeCodec.Make(Urn, new Dictionary<string, object?> { ["order_id"] = 1 }, "orders", "trace-drop")
            with { Attempts = attempts };

    private static Message Incoming(string body, string? jmsType, uint deliveryCount)
    {
        var message = new Message(body);
        if (deliveryCount > 0)
        {
            message.Header = new Header { DeliveryCount = deliveryCount };
        }

        if (jmsType is not null)
        {
            message.MessageAnnotations = new MessageAnnotations();
            message.MessageAnnotations.Map[new Amqp.Types.Symbol("x-opt-jms-type")] = jmsType;
        }

        return message;
    }

    private static Mock<IAmqpReceiver> ReceiverWith(Message message)
    {
        var receiver = new Mock<IAmqpReceiver>();
        receiver.Setup(r => r.ReceiveAsync(It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>())).ReturnsAsync(message);
        receiver.Setup(r => r.AcceptAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        receiver.Setup(r => r.ReleaseAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        receiver
            .Setup(r => r.ModifyAsync(It.IsAny<Message>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        return receiver;
    }

    private static Mock<IAmqpSender> Sender()
    {
        var sender = new Mock<IAmqpSender>();
        sender.SetupGet(s => s.Address).Returns("orders.dlq");
        sender.Setup(s => s.SendAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        return sender;
    }

    private static Dictionary<string, BabelHandler> Failing() => new()
    {
        [Urn] = (_, _, _) => throw new InvalidOperationException("boom"),
    };

    private static void AssertDropRecord(string record, string reason, string metaId, string traceId, string attempts)
    {
        Assert.Contains($"reason={reason}", record, StringComparison.Ordinal);
        Assert.Contains($"meta_id={metaId} ", record, StringComparison.Ordinal);
        Assert.Contains($"trace_id={traceId} ", record, StringComparison.Ordinal);
        Assert.Contains("queue=orders ", record, StringComparison.Ordinal);
        Assert.EndsWith($"attempts={attempts}", record, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ExhaustedHandlerWithNoSenderAcceptsAndLogsOnce()
    {
        var env = Envelope(2);
        var receiver = ReceiverWith(Incoming(EnvelopeCodec.Encode(env), Urn, 2));
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new ArtemisConsumer(receiver.Object, Failing(), new ArtemisConsumerOptions { Queue = "orders", MaxTries = 3 }).PollAsync();

        receiver.Verify(r => r.AcceptAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Once);
        AssertDropRecord(Assert.Single(capture.Messages), "exhausted", env.Meta!.Id!, "trace-drop", "3");
    }

    [Fact]
    public void LoneSurrogatesAreReplacedAndValidPairsKept()
    {
        // Built in code, not InlineData: xUnit's theory serialization itself rewrites lone surrogates.
        var cases = new (string? Input, string? Expected)[]
        {
            (null, null),
            ("plain", "plain"),
            ("pair \ud83d\ude00 kept", "pair \ud83d\ude00 kept"),
            ("lone high \ud800 end", "lone high \ufffd end"),
            ("lone low \udc00 end", "lone low \ufffd end"),
            ("trailing high \ud800", "trailing high \ufffd"),
            ("\ud800\ud800\udc00", "\ufffd\ud800\udc00"),
        };
        foreach (var (input, expected) in cases)
        {
            Assert.Equal(expected, ArtemisConsumer.ReplaceLoneSurrogates(input));
        }
    }

    [Fact]
    public async Task AHandlerErrorMessageWithALoneSurrogateStillReachesTheDlqAsValidTextAndIsAccepted()
    {
        var env = Envelope(2);
        var receiver = ReceiverWith(Incoming(EnvelopeCodec.Encode(env), Urn, 2));
        Message? sent = null;
        var sender = new Mock<IAmqpSender>();
        sender.SetupGet(s => s.Address).Returns("orders.dlq");
        sender
            .Setup(s => s.SendAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()))
            .Callback<Message, CancellationToken>((m, _) => sent = m)
            .Returns(Task.CompletedTask);
        var handlers = new Dictionary<string, BabelHandler> { [Urn] = (_, _, _) => throw new InvalidOperationException("bad \ud800 text") };

        await new ArtemisConsumer(receiver.Object, handlers, new ArtemisConsumerOptions
        {
            Queue = "orders",
            MaxTries = 3,
            DeadLetterSender = sender.Object,
        }).PollAsync();

        Assert.NotNull(sent);
        var text = new UTF8Encoding(false, true).GetString(AmqpProperties.BodyBytes(sent!)); // strict: throws on invalid UTF-8
        Assert.Equal("bad \ufffd text", EnvelopeCodec.Decode(text).DeadLetter!.Error);
        receiver.Verify(r => r.AcceptAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public void APoisonRecordNeverCarriesALoneSurrogateInItsErrorText()
    {
        var record = ArtemisConsumer.PoisonBody(Encoding.UTF8.GetBytes("not json"), "bad \ud800 text", "Ex\udc00", 1, "orders", 0);

        var text = new UTF8Encoding(false, true).GetString(record);
        using var document = System.Text.Json.JsonDocument.Parse(text);
        var block = document.RootElement.GetProperty("dead_letter");
        Assert.Equal("bad \ufffd text", block.GetProperty("error").GetString());
        Assert.Equal("Ex\ufffd", block.GetProperty("exception").GetString());
    }

    [Fact]
    public async Task RetryBelowTheCapDoesNotLog()
    {
        var env = Envelope(0);
        var receiver = ReceiverWith(Incoming(EnvelopeCodec.Encode(env), Urn, 0));
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new ArtemisConsumer(receiver.Object, Failing(), new ArtemisConsumerOptions { Queue = "orders", MaxTries = 3 }).PollAsync();

        receiver.Verify(r => r.ModifyAsync(It.IsAny<Message>(), true, false, It.IsAny<CancellationToken>()), Times.Once);
        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task ExhaustedHandlerWithASenderWritesTheDlqAndDoesNotLog()
    {
        var env = Envelope(2);
        var receiver = ReceiverWith(Incoming(EnvelopeCodec.Encode(env), Urn, 2));
        var sender = Sender();
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new ArtemisConsumer(receiver.Object, Failing(), new ArtemisConsumerOptions
        {
            Queue = "orders",
            MaxTries = 3,
            DeadLetterSender = sender.Object,
        }).PollAsync();

        sender.Verify(s => s.SendAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Once);
        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task DeadLetterStrategyWithNoSenderNeverWritesAndLogsDeadLetterDisabled()
    {
        var env = Envelope(1);
        var receiver = ReceiverWith(Incoming(EnvelopeCodec.Encode(env), Urn, 1));
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new ArtemisConsumer(receiver.Object, new Dictionary<string, BabelHandler>(), new ArtemisConsumerOptions
        {
            Queue = "orders",
            UnknownUrn = UnknownUrnStrategy.DeadLetter,
        }).PollAsync();

        receiver.Verify(r => r.AcceptAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Once);
        AssertDropRecord(Assert.Single(capture.Messages), "dead_letter_disabled", env.Meta!.Id!, "trace-drop", "1");
    }

    [Fact]
    public async Task ExplicitDeleteFailAndReleaseDoNotLog()
    {
        var env = Envelope(0);
        using var capture = new TraceCapture(env.Meta!.Id!);

        var delete = ReceiverWith(Incoming(EnvelopeCodec.Encode(env), Urn, 0));
        await new ArtemisConsumer(delete.Object, new Dictionary<string, BabelHandler>(), new ArtemisConsumerOptions
        {
            Queue = "orders",
            UnknownUrn = UnknownUrnStrategy.Delete,
        }).PollAsync();
        delete.Verify(r => r.AcceptAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Once);

        var release = ReceiverWith(Incoming(EnvelopeCodec.Encode(env), Urn, 0));
        await new ArtemisConsumer(release.Object, new Dictionary<string, BabelHandler>(), new ArtemisConsumerOptions
        {
            Queue = "orders",
            UnknownUrn = UnknownUrnStrategy.Release,
        }).PollAsync();
        release.Verify(r => r.ReleaseAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Once);

        var fail = ReceiverWith(Incoming(EnvelopeCodec.Encode(env), Urn, 0));
        await Assert.ThrowsAsync<UnknownUrnException>(() => new ArtemisConsumer(fail.Object, new Dictionary<string, BabelHandler>(), new ArtemisConsumerOptions
        {
            Queue = "orders",
        }).PollAsync());
        fail.Verify(r => r.AcceptAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Never);

        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task PoisonBodyWithNoSenderIsAcceptedAndLogsWithTheBodyIds()
    {
        const string body = "{\"job\":\"urn:babel:orders:created\",\"data\":7,\"trace_id\":\"trace-poison\",\"meta\":{\"id\":\"poison-meta-1\"}}";
        var receiver = ReceiverWith(Incoming(body, null, 4));
        using var capture = new TraceCapture("poison-meta-1");

        await new ArtemisConsumer(receiver.Object, new Dictionary<string, BabelHandler>(), new ArtemisConsumerOptions { Queue = "orders" })
            .PollAsync();

        receiver.Verify(r => r.AcceptAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Once);
        AssertDropRecord(Assert.Single(capture.Messages), "dead_letter_disabled", "poison-meta-1", "trace-poison", "4");
    }

    [Fact]
    public async Task LoneSurrogateBodyWithNoSenderIsAcceptedAndLogsADeadLetterDisabledDrop()
    {
        const string body = "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"x\":\"\\ud800\",\"trace_id\":\"trace-lone\",\"meta\":{\"id\":\"lone-meta-1\",\"schema_version\":1}}";
        var receiver = ReceiverWith(Incoming(body, Urn, 0));
        using var capture = new TraceCapture("lone-meta-1");
        var calls = 0;
        var handlers = new Dictionary<string, BabelHandler> { [Urn] = (_, _, _) => { calls++; return Task.CompletedTask; } };

        await new ArtemisConsumer(receiver.Object, handlers, new ArtemisConsumerOptions { Queue = "orders" }).PollAsync();

        Assert.Equal(0, calls);
        receiver.Verify(r => r.AcceptAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Once);
        AssertDropRecord(Assert.Single(capture.Messages), "dead_letter_disabled", "lone-meta-1", "trace-lone", "0");
    }

    [Fact]
    public async Task NonJsonPoisonBodyWithNoSenderLogsEmptyIds()
    {
        var receiver = ReceiverWith(Incoming("not-json-drop-marker-5b1c", null, 0));
        using var capture = new TraceCapture("queue=orders-nonjson");

        await new ArtemisConsumer(receiver.Object, new Dictionary<string, BabelHandler>(), new ArtemisConsumerOptions { Queue = "orders-nonjson" })
            .PollAsync();

        receiver.Verify(r => r.AcceptAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Once);
        var record = Assert.Single(capture.Messages);
        Assert.Contains("reason=dead_letter_disabled meta_id= trace_id= queue=orders-nonjson attempts=0", record, StringComparison.Ordinal);
    }

    [Fact]
    public async Task VersionGatedMessageWithNoSenderIsAcceptedAndLogsOnce()
    {
        const string body = "{\"job\":\"urn:babel:orders:created\",\"trace_id\":\"trace-gated\",\"meta\":{\"id\":\"gated-meta-1\"}}";
        var message = Incoming(body, Urn, 0);
        message.ApplicationProperties = new ApplicationProperties();
        message.ApplicationProperties.Map[AmqpProperties.SchemaVersion] = "2";
        var receiver = ReceiverWith(message);
        using var capture = new TraceCapture("gated-meta-1");

        await new ArtemisConsumer(receiver.Object, new Dictionary<string, BabelHandler>(), new ArtemisConsumerOptions { Queue = "orders" })
            .PollAsync();

        receiver.Verify(r => r.AcceptAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Once);
        AssertDropRecord(Assert.Single(capture.Messages), "dead_letter_disabled", "gated-meta-1", "trace-gated", "0");
    }

    [Fact]
    public async Task PoisonAndVersionGateWithAnExplicitDeleteDoNotLog()
    {
        const string body = "{\"job\":\"urn:babel:orders:created\",\"data\":7,\"trace_id\":\"t\",\"meta\":{\"id\":\"poison-meta-delete\"}}";
        var receiver = ReceiverWith(Incoming(body, null, 0));
        using var capture = new TraceCapture("poison-meta-delete");

        await new ArtemisConsumer(receiver.Object, new Dictionary<string, BabelHandler>(), new ArtemisConsumerOptions
        {
            Queue = "orders",
            UnknownUrn = UnknownUrnStrategy.Delete,
        }).PollAsync();

        receiver.Verify(r => r.AcceptAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Once);
        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task PoisonBodyWithASenderDoesNotLog()
    {
        const string body = "{\"job\":\"urn:babel:orders:created\",\"data\":7,\"trace_id\":\"t\",\"meta\":{\"id\":\"poison-meta-dlq\"}}";
        var receiver = ReceiverWith(Incoming(body, null, 0));
        var sender = Sender();
        using var capture = new TraceCapture("poison-meta-dlq");

        await new ArtemisConsumer(receiver.Object, new Dictionary<string, BabelHandler>(), new ArtemisConsumerOptions
        {
            Queue = "orders",
            DeadLetterSender = sender.Object,
        }).PollAsync();

        sender.Verify(s => s.SendAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Once);
        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task AThrowingTraceListenerNeverDisturbsTheAccept()
    {
        var env = Envelope(0);
        var receiver = ReceiverWith(Incoming(EnvelopeCodec.Encode(env), Urn, 0));
        using var listener = new ThrowingListener(env.Meta!.Id!);

        await new ArtemisConsumer(receiver.Object, new Dictionary<string, BabelHandler>(), new ArtemisConsumerOptions
        {
            Queue = "orders",
            UnknownUrn = UnknownUrnStrategy.DeadLetter,
        }).PollAsync();

        receiver.Verify(r => r.AcceptAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()), Times.Once);
    }
}
