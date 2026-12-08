using Payments.Api.Recovery;

namespace Payments.Api.Tests.Recovery;

public sealed class RecoveryDrillOptionsTests
{
    [Theory]
    [InlineData("Production")]
    [InlineData("Development")]
    [InlineData("")]
    public void Drill_Is_Disabled_Outside_The_Drill_Environment(string environment)
    {
        var options = new RecoveryOptions { DrillPaymentId = Guid.NewGuid() };
        options.RestrictDrill(environment);
        Assert.Null(options.DrillPaymentId);
    }

    [Fact]
    public void Drill_Environment_Requires_An_Explicit_Payment_Id()
    {
        var options = new RecoveryOptions();
        options.RestrictDrill("RecoveryDrill");
        Assert.Null(options.DrillPaymentId);
        var id = Guid.NewGuid();
        options.DrillPaymentId = id;
        options.RestrictDrill("recoverydrill");
        Assert.Equal(id, options.DrillPaymentId);
    }
}
