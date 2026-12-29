using RedisMQ.Broker.Server;
using Xunit;

namespace RedisMQ.Broker.Tests;

// Tune-value guard rails: the offer is built from these options, and a bad value
// reaches the wire as an invalid frame-max or a negative signed-short channel-max.
// Validate() must refuse them at startup instead.
public sealed class BrokerOptionsValidationTests
{
    [Theory]
    [InlineData(0u)]
    [InlineData(4095u)]
    public void FrameMax_below_the_protocol_minimum_is_rejected(uint frameMax)
    {
        var options = new BrokerServerOptions { FrameMax = frameMax };

        var failure = Assert.Throws<BrokerConfigurationException>(
            () => options.Validate());
        Assert.Contains("FrameMax", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void FrameMax_above_int_max_is_rejected()
    {
        var options = new BrokerServerOptions { FrameMax = (uint)int.MaxValue + 1 };

        var failure = Assert.Throws<BrokerConfigurationException>(
            () => options.Validate());
        Assert.Contains("FrameMax", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ChannelMax_above_the_signed_short_range_is_rejected()
    {
        var options = new BrokerServerOptions { ChannelMax = 32768 };

        var failure = Assert.Throws<BrokerConfigurationException>(
            () => options.Validate());
        Assert.Contains("ChannelMax", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Negative_max_connections_is_rejected()
    {
        var options = new BrokerServerOptions { MaxConnections = -1 };

        var failure = Assert.Throws<BrokerConfigurationException>(
            () => options.Validate());
        Assert.Contains("MaxConnections", failure.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(536_870_913L)]
    public void MaxMessageSize_outside_the_supported_range_is_rejected(long maxMessageSize)
    {
        var options = new BrokerServerOptions { MaxMessageSize = maxMessageSize };

        var failure = Assert.Throws<BrokerConfigurationException>(
            () => options.Validate());
        Assert.Contains("MaxMessageSize", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Null_socket_options_are_rejected()
    {
        var options = new BrokerServerOptions { Socket = null! };

        var failure = Assert.Throws<BrokerConfigurationException>(
            () => options.Validate());
        Assert.Contains("Socket", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Valid_tune_values_pass()
    {
        new BrokerServerOptions { FrameMax = 4096, ChannelMax = 32767 }.Validate();
        new BrokerServerOptions { FrameMax = 131072, ChannelMax = 0 }.Validate();
    }
}
