using RedisMQ.Broker.Server;
using RedisMQ.Management;
using Xunit;

namespace RedisMQ.Management.Tests;

public sealed class ManagementOptionsTests
{
    private const string Key = "0123456789abcdef";

    [Fact]
    public void Defaults_are_loopback_and_bounded()
    {
        var options = new BrokerManagementOptions { ApiKey = Key };

        options.Validate();

        Assert.Equal("http://127.0.0.1:15672/", options.NormalizedPrefix);
        Assert.Equal(65536, options.MaxRequestBodyBytes);
    }

    [Fact]
    public void A_prefix_without_a_trailing_slash_is_normalized()
    {
        var options = new BrokerManagementOptions
        {
            ApiKey = Key,
            Prefix = "http://127.0.0.1:15672",
        };

        options.Validate();

        Assert.Equal("http://127.0.0.1:15672/", options.NormalizedPrefix);
    }

    [Fact]
    public void A_short_api_key_is_refused()
    {
        var options = new BrokerManagementOptions { ApiKey = "short" };

        Assert.Throws<BrokerConfigurationException>(options.Validate);
    }

    [Fact]
    public void A_non_http_prefix_is_refused()
    {
        var options = new BrokerManagementOptions
        {
            ApiKey = Key,
            Prefix = "ftp://127.0.0.1:1/",
        };

        Assert.Throws<BrokerConfigurationException>(options.Validate);
    }

    [Fact]
    public void A_prefix_with_a_path_is_refused()
    {
        var options = new BrokerManagementOptions
        {
            ApiKey = Key,
            Prefix = "http://127.0.0.1:15672/admin/",
        };

        Assert.Throws<BrokerConfigurationException>(options.Validate);
    }

    [Fact]
    public void A_zero_body_limit_is_refused()
    {
        var options = new BrokerManagementOptions
        {
            ApiKey = Key,
            MaxRequestBodyBytes = 0,
        };

        Assert.Throws<BrokerConfigurationException>(options.Validate);
    }
}
