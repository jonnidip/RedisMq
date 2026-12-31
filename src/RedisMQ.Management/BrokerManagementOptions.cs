using RedisMQ.Broker.Server;

namespace RedisMQ.Management;

/// <summary>
/// Settings for the optional HTTP management surface. The API key is required: the
/// listener has no anonymous mode, and responses can create accounts and vhosts.
/// The default prefix binds loopback only; a deployment that exposes the endpoint
/// should terminate TLS and add network controls in front of it.
/// </summary>
public sealed class BrokerManagementOptions
{
    /// <summary>The shortest accepted API key. Shorter secrets are configuration
    /// mistakes, not runtime conditions to tolerate.</summary>
    public const int MinApiKeyLength = 16;

    /// <summary>The largest accepted request body.</summary>
    public const int MaxBodyLimit = 1_048_576;

    /// <summary>An absolute HTTP(S) prefix with a root path, understood by
    /// <c>HttpListener</c>.</summary>
    public string Prefix { get; set; } = "http://127.0.0.1:15672/";

    /// <summary>The bearer token every request must present. Required.</summary>
    public string ApiKey { get; set; } = string.Empty;

    /// <summary>The maximum JSON request body in bytes.</summary>
    public int MaxRequestBodyBytes { get; set; } = 65536;

    internal string NormalizedPrefix { get; private set; } = "http://127.0.0.1:15672/";

    /// <summary>Validates the endpoint and secret. Throws
    /// <see cref="BrokerConfigurationException"/> before a listener can bind.</summary>
    public void Validate()
    {
        ValidateApiKey();
        ValidatePrefix();
        ValidateMaxRequestBodyBytes();
        NormalizedPrefix = Prefix.EndsWith('/') ? Prefix : Prefix + "/";
    }

    private void ValidateApiKey()
    {
        if (string.IsNullOrWhiteSpace(ApiKey) || ApiKey.Length < MinApiKeyLength)
        {
            throw new BrokerConfigurationException(
                $"Management:ApiKey must be at least {MinApiKeyLength} characters");
        }
    }

    private void ValidatePrefix()
    {
        if (!Uri.TryCreate(Prefix, UriKind.Absolute, out var prefix)
            || !IsValidPrefix(prefix))
        {
            throw new BrokerConfigurationException(
                "Management:Prefix must be an absolute http:// or https:// prefix with a root path");
        }
    }

    private static bool IsValidPrefix(Uri prefix) =>
        (prefix.Scheme == Uri.UriSchemeHttp || prefix.Scheme == Uri.UriSchemeHttps)
        && prefix.AbsolutePath == "/"
        && prefix.UserInfo.Length == 0
        && prefix.Query.Length == 0
        && prefix.Fragment.Length == 0;

    private void ValidateMaxRequestBodyBytes()
    {
        if (MaxRequestBodyBytes < 1 || MaxRequestBodyBytes > MaxBodyLimit)
        {
            throw new BrokerConfigurationException(
                $"Management:MaxRequestBodyBytes must be between 1 and {MaxBodyLimit}");
        }
    }
}
