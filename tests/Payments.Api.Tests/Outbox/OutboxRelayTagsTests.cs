using System.Diagnostics;
using Contracts;
using Payments.Api.Outbox;

namespace Payments.Api.Tests.Outbox;

/// <summary>What the span of a published batch says of where its messages went.</summary>
public sealed class OutboxRelayTagsTests
{
    [Fact]
    public void Batch_Of_One_Topic_Names_It()
    {
        using var span = new Activity("outbox publish");

        OutboxRelay.TagTopics(span, [Topics.PaymentsFinalized, Topics.PaymentsFinalized]);

        Assert.Equal([new("messaging.destination.name", Topics.PaymentsFinalized)], span.TagObjects);
    }

    [Fact]
    public void Mixed_Batch_Names_No_Destination_And_Counts_The_Messages_Of_Each_Topic()
    {
        using var span = new Activity("outbox publish");

        OutboxRelay.TagTopics(span, [Topics.PaymentsCaptured, Topics.PaymentsFinalized, Topics.PaymentsCaptured]);

        Assert.Null(span.GetTagItem("messaging.destination.name"));
        Assert.Equal(2, span.GetTagItem("outbox.message_count.payments.captured"));
        Assert.Equal(1, span.GetTagItem("outbox.message_count.payments.finalized"));
    }
}
