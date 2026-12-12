using RedisMQ.Broker.Server;
using Xunit;

namespace RedisMQ.Broker.Tests;

public sealed class BrokerTlsOptionsValidationTests
{
    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Tls_handshake_timeout_must_be_positive(int seconds)
    {
        var options = new BrokerServerOptions
        {
            Users = [BrokerUser.FullAccess("u", "pw", "/")],
            Tls = new BrokerTlsOptions
            {
                Enabled = true,
                CertificatePath = "unused.pfx",
                HandshakeTimeout = TimeSpan.FromSeconds(seconds),
            },
        };

        BrokerConfigurationException failure = Assert.Throws<BrokerConfigurationException>(
            () => options.Validate());
        Assert.Contains("HandshakeTimeout", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Positive_tls_handshake_timeout_is_accepted()
    {
        var options = new BrokerServerOptions
        {
            Users = [BrokerUser.FullAccess("u", "pw", "/")],
            Tls = new BrokerTlsOptions
            {
                Enabled = true,
                CertificatePath = "unused.pfx",
                HandshakeTimeout = TimeSpan.FromSeconds(5),
            },
        };

        options.Validate(); // TLS material is loaded later by the listener
    }
}
