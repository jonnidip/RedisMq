using System.Net;
using System.Text.Json;
using RedisMQ.Management;
using Xunit;

namespace RedisMQ.Management.Tests;

public sealed class ManagementServerTests
{
    private static CancellationToken Cancellation => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Requests_without_the_api_key_are_rejected()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient(apiKey: null);

        using HttpResponseMessage response = await client.GetAsync("v1/health", Cancellation);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
        Assert.Contains(
            "Bearer",
            response.Headers.WwwAuthenticate.ToString(),
            StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task A_wrong_api_key_is_rejected()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient(apiKey: "wrong-key-0123456789");

        using HttpResponseMessage response = await client.GetAsync("v1/health", Cancellation);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
    }

    [Fact]
    public async Task Health_reports_live_state_and_counts()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.GetAsync("v1/health", Cancellation);
        using JsonDocument body =
            await TestManagementHost.ReadJsonAsync(response, Cancellation);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.True(body.RootElement.GetProperty("live").GetBoolean());
        Assert.Equal(0, body.RootElement.GetProperty("activeConnections").GetInt32());
        Assert.Equal(0, body.RootElement.GetProperty("activeChannels").GetInt32());
    }

    [Fact]
    public async Task An_unknown_route_is_not_found()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.GetAsync("v1/missing", Cancellation);

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
    }

    [Fact]
    public async Task A_wrong_method_is_refused_with_allow()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.PostAsync(
            "v1/users",
            TestManagementHost.Json("{}"),
            Cancellation);

        Assert.Equal(HttpStatusCode.MethodNotAllowed, response.StatusCode);
        Assert.Contains("PUT", response.Content.Headers.Allow);
    }

    [Fact]
    public async Task A_second_start_is_refused()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => host.Management.StartAsync(Cancellation));
    }

    [Fact]
    public async Task An_oversized_body_is_refused_before_parsing()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync(
            options => options.MaxRequestBodyBytes = 32);
        using HttpClient client = host.CreateClient();

        string name = new('t', 64);
        using HttpResponseMessage response = await client.PutAsync(
            "v1/vhosts",
            TestManagementHost.Json(JsonSerializer.Serialize(new { name })),
            Cancellation);

        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Equal(["/"], host.Broker.Accounts.Vhosts);
    }
}
