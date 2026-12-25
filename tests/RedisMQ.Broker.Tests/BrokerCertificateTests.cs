using System;
using System.IO;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;
using Xunit;

namespace RedisMQ.Broker.Tests;

// BrokerCertificate.Load is the startup gate for TLS material: every malformed or
// missing file must surface as a BrokerConfigurationException with an actionable
// message instead of an unhandled cryptographic exception.
public sealed class BrokerCertificateTests
{
    [Fact]
    public void Missing_certificate_path_is_a_configuration_error()
    {
        var options = new BrokerTlsOptions
        {
            Enabled = true,
            CertificatePath = "  ",
        };

        BrokerConfigurationException failure = Assert.Throws<BrokerConfigurationException>(
            () => BrokerCertificate.Load(options));

        Assert.Contains("no tls certificate path", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Missing_certificate_file_is_a_configuration_error()
    {
        string path = Path.Combine(Path.GetTempPath(), $"redismq-missing-{Guid.NewGuid():N}.pfx");
        var options = new BrokerTlsOptions
        {
            Enabled = true,
            CertificatePath = path,
        };

        BrokerConfigurationException failure = Assert.Throws<BrokerConfigurationException>(
            () => BrokerCertificate.Load(options));

        Assert.Contains("does not exist", failure.Message, StringComparison.Ordinal);
        Assert.Contains(path, failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Malformed_pfx_is_reported_with_its_path()
    {
        string path = WriteTemp("bad.pfx", [0x00, 0x01, 0x02, 0x03]);
        try
        {
            var options = new BrokerTlsOptions
            {
                Enabled = true,
                CertificatePath = path,
            };

            BrokerConfigurationException failure = Assert.Throws<BrokerConfigurationException>(
                () => BrokerCertificate.Load(options));

            Assert.Contains("Could not load the TLS PFX certificate", failure.Message, StringComparison.Ordinal);
            Assert.Contains(path, failure.Message, StringComparison.Ordinal);
            Assert.IsAssignableFrom<CryptographicException>(failure.InnerException);
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public void Missing_pem_key_file_is_a_configuration_error()
    {
        string certPath = WriteTemp("cert.pem", "not-used");
        string keyPath = Path.Combine(Path.GetTempPath(), $"redismq-missing-key-{Guid.NewGuid():N}.pem");
        try
        {
            var options = new BrokerTlsOptions
            {
                Enabled = true,
                CertificatePath = certPath,
                CertificateKeyPath = keyPath,
            };

            BrokerConfigurationException failure = Assert.Throws<BrokerConfigurationException>(
                () => BrokerCertificate.Load(options));

            Assert.Contains("tls certificate key", failure.Message, StringComparison.Ordinal);
            Assert.Contains(keyPath, failure.Message, StringComparison.Ordinal);
        }
        finally
        {
            File.Delete(certPath);
        }
    }

    [Fact]
    public void Malformed_pem_pair_is_reported()
    {
        string certPath = WriteTemp("cert.pem", "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n");
        string keyPath = WriteTemp("key.pem", "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n");
        try
        {
            var options = new BrokerTlsOptions
            {
                Enabled = true,
                CertificatePath = certPath,
                CertificateKeyPath = keyPath,
            };

            BrokerConfigurationException failure = Assert.Throws<BrokerConfigurationException>(
                () => BrokerCertificate.Load(options));

            Assert.Contains("Could not load the TLS PEM certificate", failure.Message, StringComparison.Ordinal);
            Assert.IsAssignableFrom<CryptographicException>(failure.InnerException);
        }
        finally
        {
            File.Delete(certPath);
            File.Delete(keyPath);
        }
    }

    [Fact]
    public void Certificate_without_a_private_key_is_rejected()
    {
        string certPath = WriteTemp("public.pem", "placeholder");
        string pfxPath = Path.Combine(Path.GetTempPath(), $"redismq-public-{Guid.NewGuid():N}.pfx");
        try
        {
            using RSA key = RSA.Create(2048);
            var request = new CertificateRequest(
                "CN=public-only", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
            using X509Certificate2 full = request.CreateSelfSigned(
                DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
            File.WriteAllText(certPath, full.ExportCertificatePem());

            using X509Certificate2 publicOnly = X509Certificate2.CreateFromPem(File.ReadAllText(certPath));
            File.WriteAllBytes(pfxPath, publicOnly.Export(X509ContentType.Pkcs12));

            var options = new BrokerTlsOptions
            {
                Enabled = true,
                CertificatePath = pfxPath,
            };

            BrokerConfigurationException failure = Assert.Throws<BrokerConfigurationException>(
                () => BrokerCertificate.Load(options));

            Assert.Contains("has no private key", failure.Message, StringComparison.Ordinal);
        }
        finally
        {
            File.Delete(certPath);
            File.Delete(pfxPath);
        }
    }

    [Fact]
    public void Required_client_certificate_without_a_ca_path_is_a_configuration_error()
    {
        using var certificates = new TestCertificates();
        var options = new BrokerTlsOptions
        {
            Enabled = true,
            CertificatePath = certificates.ServerPfxPath,
            CertificatePassword = TestCertificates.Password,
            ClientCertificateRequired = true,
            ClientCertificateAuthorityPath = "",
        };

        BrokerConfigurationException failure = Assert.Throws<BrokerConfigurationException>(
            () => BrokerCertificate.Load(options));

        Assert.Contains("no tls client certificate authority path", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Malformed_client_ca_bundle_is_reported()
    {
        using var certificates = new TestCertificates();
        string caPath = WriteTemp(
            "bad-ca.pem",
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n");
        try
        {
            var options = new BrokerTlsOptions
            {
                Enabled = true,
                CertificatePath = certificates.ServerPfxPath,
                CertificatePassword = TestCertificates.Password,
                ClientCertificateRequired = true,
                ClientCertificateAuthorityPath = caPath,
            };

            BrokerConfigurationException failure = Assert.Throws<BrokerConfigurationException>(
                () => BrokerCertificate.Load(options));

            Assert.Contains("Could not load the TLS client CA bundle", failure.Message, StringComparison.Ordinal);
            Assert.IsAssignableFrom<CryptographicException>(failure.InnerException);
        }
        finally
        {
            File.Delete(caPath);
        }
    }

    [Fact]
    public void Empty_client_ca_bundle_is_rejected()
    {
        using var certificates = new TestCertificates();
        string caPath = WriteTemp("empty-ca.pem", "# no certificates here\n");
        try
        {
            var options = new BrokerTlsOptions
            {
                Enabled = true,
                CertificatePath = certificates.ServerPfxPath,
                CertificatePassword = TestCertificates.Password,
                ClientCertificateRequired = true,
                ClientCertificateAuthorityPath = caPath,
            };

            BrokerConfigurationException failure = Assert.Throws<BrokerConfigurationException>(
                () => BrokerCertificate.Load(options));

            Assert.Contains("contains no certificates", failure.Message, StringComparison.Ordinal);
        }
        finally
        {
            File.Delete(caPath);
        }
    }

    private static string WriteTemp(string name, string contents) =>
        WriteTemp(name, System.Text.Encoding.UTF8.GetBytes(contents));

    private static string WriteTemp(string name, byte[] contents)
    {
        string path = Path.Combine(Path.GetTempPath(), $"redismq-{Guid.NewGuid():N}-{name}");
        File.WriteAllBytes(path, contents);
        return path;
    }
}
