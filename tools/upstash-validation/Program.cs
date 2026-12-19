using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Redis;
using StackExchange.Redis;

namespace UpstashValidation;

internal static class Program
{
    private const string UpstashUrl = "rediss://default:gQAAAAAAAZkhAQIgcDI0MzA2MjA2YTJhOGI0ZWM1OTAzNDJiODY1MTI2MDcxOQ@top-hamster-104737.upstash.io:6379";

    private static async Task Main()
    {
        Console.WriteLine("=== Upstash Redis Capability Validation ===");
        Console.WriteLine($"Endpoint: top-hamster-104737.upstash.io");
        Console.WriteLine();

        ConnectionMultiplexer? mux = null;
        try
        {
            // NOTE: ConfigurationOptions.Parse("rediss://...") is broken in
            // StackExchange.Redis 2.8.16 — it does not set Ssl, mangles SslHost,
            // and leaves EndPoints malformed. Construct ConfigurationOptions
            // manually instead.
            var uri = new Uri(UpstashUrl);
            var config = new ConfigurationOptions
            {
                EndPoints = { $"{uri.Host}:{uri.Port}" },
                User = uri.UserInfo.Split(':')[0],
                Password = uri.UserInfo.Split(':')[1],
                ConnectTimeout = 15000,
                SyncTimeout = 15000,
                AbortOnConnectFail = false,
                Ssl = true,
            };
            config.CertificateValidation += (_, _, _, _) => true;

            mux = await ConnectionMultiplexer.ConnectAsync(config);
            IDatabase db = mux.GetDatabase();

            Console.WriteLine("--- Connection & PING ---");
            string ping = await ExecuteSafe(db, () => db.ExecuteAsync("PING"), "PING");
            Console.WriteLine($"PING: {ping}");
            Console.WriteLine($"IsConnected: {mux.IsConnected}");
            Console.WriteLine();

            Console.WriteLine("--- INFO server ---");
            string infoServer = await InfoSection(db, "server") ?? "(null)";
            Console.WriteLine(infoServer);
            Console.WriteLine();

            Console.WriteLine("--- INFO memory ---");
            string infoMemory = await InfoSection(db, "memory") ?? "(null)";
            Console.WriteLine(infoMemory);
            Console.WriteLine();

            Console.WriteLine("--- INFO persistence ---");
            string infoPersistence = await InfoSection(db, "persistence") ?? "(null)";
            Console.WriteLine(infoPersistence);
            Console.WriteLine();

            Console.WriteLine("--- INFO cluster ---");
            string infoCluster = await InfoSection(db, "cluster") ?? "(null)";
            Console.WriteLine(infoCluster);
            Console.WriteLine();

            Console.WriteLine("--- CLUSTER INFO ---");
            string clusterInfo = await ExecuteSafe(db, () => db.ExecuteAsync("CLUSTER", "INFO"), "CLUSTER INFO") ?? "(null)";
            Console.WriteLine(clusterInfo);
            Console.WriteLine();

            Console.WriteLine("--- CONFIG GET maxmemory-policy ---");
            string cfgPolicy = await ExecuteSafe(db, () => db.ExecuteAsync("CONFIG", "GET", "maxmemory-policy"), "CONFIG GET maxmemory-policy") ?? "(null/error)";
            Console.WriteLine(cfgPolicy);
            Console.WriteLine();

            Console.WriteLine("--- CONFIG GET appendonly ---");
            string cfgAof = await ExecuteSafe(db, () => db.ExecuteAsync("CONFIG", "GET", "appendonly"), "CONFIG GET appendonly") ?? "(null/error)";
            Console.WriteLine(cfgAof);
            Console.WriteLine();

            Console.WriteLine("--- CONFIG GET appendfsync ---");
            string cfgFsync = await ExecuteSafe(db, () => db.ExecuteAsync("CONFIG", "GET", "appendfsync"), "CONFIG GET appendfsync") ?? "(null/error)";
            Console.WriteLine(cfgFsync);
            Console.WriteLine();

            Console.WriteLine("--- COMMAND INFO BLPOP ---");
            string cmdBlpop = await ExecuteSafe(db, () => db.ExecuteAsync("COMMAND", "INFO", "BLPOP"), "COMMAND INFO BLPOP") ?? "(null/error)";
            Console.WriteLine(cmdBlpop);
            Console.WriteLine();

            Console.WriteLine("--- COMMAND INFO EVAL ---");
            string cmdEval = await ExecuteSafe(db, () => db.ExecuteAsync("COMMAND", "INFO", "EVAL"), "COMMAND INFO EVAL") ?? "(null/error)";
            Console.WriteLine(cmdEval);
            Console.WriteLine();

            Console.WriteLine("--- COMMAND INFO XAUTOCLAIM ---");
            string cmdXautoclaim = await ExecuteSafe(db, () => db.ExecuteAsync("COMMAND", "INFO", "XAUTOCLAIM"), "COMMAND INFO XAUTOCLAIM") ?? "(null/error)";
            Console.WriteLine(cmdXautoclaim);
            Console.WriteLine();

            // Now run the actual probe (same code path the engine uses at startup)
            Console.WriteLine("=== RedisCapabilityProbe.Probe(db) ===");
            RedisCapabilities capabilities = RedisCapabilityProbe.Probe(db);
            PrintCapabilities(capabilities);
            Console.WriteLine();

            Console.WriteLine("=== RedisDurabilityGate.Evaluate(capabilities) ===");
            IReadOnlyList<RedisDurabilityIssue> issues = RedisDurabilityGate.Evaluate(capabilities);
            Console.WriteLine($"Issues found: {issues.Count}");
            foreach (var issue in issues)
            {
                Console.WriteLine($"  {issue.Kind}: {issue.Detail}");
            }
            Console.WriteLine();

            foreach (RedisDurabilityPolicy policy in new[] { RedisDurabilityPolicy.Refuse, RedisDurabilityPolicy.Warn, RedisDurabilityPolicy.Off })
            {
                if (policy == RedisDurabilityPolicy.Off)
                {
                    Console.WriteLine($"Policy={policy}: OK (gate skipped entirely, silent)");
                }
                else if (issues.Count == 0)
                {
                    Console.WriteLine($"Policy={policy}: OK (no issues, clean start)");
                }
                else if (policy == RedisDurabilityPolicy.Warn)
                {
                    Console.WriteLine($"Policy={policy}: would log RedisDurabilityWarning and start");
                    foreach (var issue in issues)
                    {
                        Console.WriteLine($"  Issue: {issue.Kind} - {issue.Detail}");
                    }
                }
                else // Refuse
                {
                    Console.WriteLine($"Policy={policy}: would throw BrokerConfigurationException");
                    foreach (var issue in issues)
                    {
                        Console.WriteLine($"  Issue: {issue.Kind} - {issue.Detail}");
                    }
                }
                Console.WriteLine();
            }

            // Summary of what the handoff asks to capture
            Console.WriteLine("=== Handoff §1 Capture Summary ===");
            Console.WriteLine($"Provider: {capabilities.Provider}");
            Console.WriteLine($"Profile: {capabilities.Profile}");
            Console.WriteLine($"Experimental: {capabilities.Experimental}");
            Console.WriteLine($"ConfigAccessible: {capabilities.ConfigAccessible}");
            Console.WriteLine($"PersistenceGovernedByService: {capabilities.PersistenceGovernedByService}");
            Console.WriteLine($"AofAckWindow: {capabilities.AofAckWindow}");
            Console.WriteLine($"ReclaimCommand: {capabilities.ReclaimCommand}");
            Console.WriteLine($"ProbeError: {capabilities.ProbeError ?? "(none)"}");
            Console.WriteLine($"RedisVersion: {capabilities.RedisVersion}");
            Console.WriteLine($"VersionAtLeast7: {capabilities.VersionAtLeast7}");
            Console.WriteLine($"ClusterEnabled: {capabilities.ClusterEnabled}");
            Console.WriteLine($"ClusterState: {capabilities.ClusterState}");
            Console.WriteLine($"MaxMemoryPolicy: {capabilities.MaxMemoryPolicy}");
            Console.WriteLine($"AofEnabled: {capabilities.AofEnabled}");
            Console.WriteLine($"AofFsync: {capabilities.AofFsync}");
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"FATAL: {ex}");
            Environment.ExitCode = 1;
        }
        finally
        {
            if (mux is not null)
            {
                await mux.CloseAsync();
            }
        }
    }

    private static async Task<string?> InfoSection(IDatabase db, string section)
    {
        return await ExecuteSafe(db, () => db.ExecuteAsync("INFO", section), $"INFO {section}");
    }

    private static async Task<string?> ExecuteSafe(IDatabase db, Func<Task<RedisResult>> func, string label)
    {
        try
        {
            RedisResult result = await func();
            if (result.IsNull)
            {
                return null;
            }
            return result.ToString();
        }
        catch (Exception ex)
        {
            return $"[ERROR] {ex.GetType().Name}: {Sanitize(ex.Message)}";
        }
    }

    private static string Sanitize(string message)
    {
        message = System.Text.RegularExpressions.Regex.Replace(
            message,
            @"(?i)(password|passwd|pwd|secret|token)\s*=\s*[^,;\s]+",
            "$1=***");
        message = System.Text.RegularExpressions.Regex.Replace(message, @"\s+", " ").Trim();
        return message.Length > 200 ? message[..200] + "..." : message;
    }

    private static void PrintCapabilities(RedisCapabilities c)
    {
        Console.WriteLine($"  Profile: {c.Profile}");
        Console.WriteLine($"  Experimental: {c.Experimental}");
        Console.WriteLine($"  Provider: {c.Provider ?? "(none)"}");
        Console.WriteLine($"  RedisVersion: {c.RedisVersion ?? "(none)"}");
        Console.WriteLine($"  VersionAtLeast7: {c.VersionAtLeast7}");
        Console.WriteLine($"  ClusterEnabled: {c.ClusterEnabled}");
        Console.WriteLine($"  ClusterState: {c.ClusterState ?? "(none)"}");
        Console.WriteLine($"  ConfigAccessible: {c.ConfigAccessible}");
        Console.WriteLine($"  MaxMemoryPolicy: {c.MaxMemoryPolicy ?? "(none)"}");
        Console.WriteLine($"  AofEnabled: {c.AofEnabled}");
        Console.WriteLine($"  AofFsync: {c.AofFsync ?? "(none)"}");
        Console.WriteLine($"  AofAckWindow: {c.AofAckWindow}");
        Console.WriteLine($"  BlockingCommandsSupported: {c.BlockingCommandsSupported}");
        Console.WriteLine($"  LuaSupported: {c.LuaSupported}");
        Console.WriteLine($"  AutoClaimSupported: {c.AutoClaimSupported}");
        Console.WriteLine($"  ReclaimCommand: {c.ReclaimCommand}");
        Console.WriteLine($"  UsesBlockingCommands: {c.UsesBlockingCommands}");
        Console.WriteLine($"  UsesLua: {c.UsesLua}");
        Console.WriteLine($"  PersistenceGovernedByService: {c.PersistenceGovernedByService}");
        Console.WriteLine($"  ProbeError: {c.ProbeError ?? "(none)"}");
    }

    private sealed class RecordingLogSink : IBrokerLogSink
    {
        public List<BrokerLogEntry> Entries { get; } = [];
        public bool IsEnabled(BrokerLogLevel level) => true;
        public void Log(in BrokerLogEntry entry)
        {
            Entries.Add(entry);
        }
    }
}
