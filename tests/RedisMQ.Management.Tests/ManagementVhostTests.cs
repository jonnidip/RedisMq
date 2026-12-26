using System.Net;
using System.Text.Json;
using RedisMQ.Broker.Memory;
using Xunit;

namespace RedisMQ.Management.Tests;

public sealed class ManagementVhostTests
{
    private static CancellationToken Cancellation => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Vhosts_are_listed()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.GetAsync("v1/vhosts", Cancellation);
        using JsonDocument body = await TestManagementHost.ReadJsonAsync(response, Cancellation);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal(["/"], ReadVhosts(body));
    }

    [Fact]
    public async Task A_new_vhost_is_created_then_reported_as_existing()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage first = await PutVhostAsync(client, "team");
        using JsonDocument firstBody = await TestManagementHost.ReadJsonAsync(first, Cancellation);

        Assert.Equal(HttpStatusCode.Created, first.StatusCode);
        Assert.True(firstBody.RootElement.GetProperty("added").GetBoolean());

        using HttpResponseMessage second = await PutVhostAsync(client, "team");
        using JsonDocument secondBody = await TestManagementHost.ReadJsonAsync(second, Cancellation);

        Assert.Equal(HttpStatusCode.OK, second.StatusCode);
        Assert.False(secondBody.RootElement.GetProperty("added").GetBoolean());
    }

    [Fact]
    public async Task An_added_vhost_is_listed_and_can_be_removed()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using (HttpResponseMessage put = await PutVhostAsync(client, "team"))
        {
            Assert.Equal(HttpStatusCode.Created, put.StatusCode);
        }

        Assert.Contains("team", await ListVhostsAsync(client));

        using HttpResponseMessage delete =
            await client.DeleteAsync("v1/vhosts?name=team", Cancellation);
        Assert.Equal(HttpStatusCode.NoContent, delete.StatusCode);
        Assert.DoesNotContain("team", await ListVhostsAsync(client));

        using HttpResponseMessage repeat =
            await client.DeleteAsync("v1/vhosts?name=team", Cancellation);
        Assert.Equal(HttpStatusCode.NotFound, repeat.StatusCode);
    }

    [Fact]
    public async Task A_vhost_that_still_holds_a_queue_cannot_be_removed()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using (HttpResponseMessage put = await PutVhostAsync(client, "team"))
        {
            Assert.Equal(HttpStatusCode.Created, put.StatusCode);
        }

        host.Engine.DeclareQueue(new QueueInfo("team", "orders"));

        using HttpResponseMessage delete =
            await client.DeleteAsync("v1/vhosts?name=team", Cancellation);

        Assert.Equal(HttpStatusCode.Conflict, delete.StatusCode);
        Assert.Contains("team", await ListVhostsAsync(client));
    }

    [Fact]
    public async Task An_empty_vhost_name_is_refused()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await PutVhostAsync(client, "");

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal(["/"], await ListVhostsAsync(client));
    }

    [Theory]
    [InlineData("")]
    [InlineData("not json")]
    [InlineData("[]")]
    [InlineData("null")]
    [InlineData("""{"name":123}""")]
    [InlineData("""{"other":"team"}""")]
    public async Task A_malformed_vhost_put_is_refused(string json)
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.PutAsync(
            "v1/vhosts", TestManagementHost.Json(json), Cancellation);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal(["/"], host.Broker.Accounts.Vhosts);
    }

    [Fact]
    public async Task Deleting_a_vhost_without_a_name_is_refused()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage missing =
            await client.DeleteAsync("v1/vhosts", Cancellation);
        using HttpResponseMessage empty =
            await client.DeleteAsync("v1/vhosts?name=", Cancellation);

        Assert.Equal(HttpStatusCode.BadRequest, missing.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, empty.StatusCode);
        Assert.Equal(["/"], await ListVhostsAsync(client));
    }

    [Fact]
    public async Task A_vhost_name_containing_a_slash_round_trips()
    {
        const string name = "team/blue";
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using (HttpResponseMessage put = await PutVhostAsync(client, name))
        {
            Assert.Equal(HttpStatusCode.Created, put.StatusCode);
        }

        Assert.Contains(name, await ListVhostsAsync(client));

        using HttpResponseMessage delete = await client.DeleteAsync(
            $"v1/vhosts?name={Uri.EscapeDataString(name)}",
            Cancellation);

        Assert.Equal(HttpStatusCode.NoContent, delete.StatusCode);
        Assert.DoesNotContain(name, await ListVhostsAsync(client));
    }

    private static Task<HttpResponseMessage> PutVhostAsync(HttpClient client, string name) =>
        client.PutAsync(
            "v1/vhosts",
            TestManagementHost.Json(
                JsonSerializer.Serialize(new { name })),
            Cancellation);

    private static async Task<string[]> ListVhostsAsync(HttpClient client)
    {
        using HttpResponseMessage response = await client.GetAsync("v1/vhosts", Cancellation);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        using JsonDocument body =
            await TestManagementHost.ReadJsonAsync(response, Cancellation);
        return ReadVhosts(body);
    }

    private static string[] ReadVhosts(JsonDocument body) =>
        [.. body.RootElement
            .GetProperty("vhosts")
            .EnumerateArray()
            .Select(vhost => vhost.GetString()!)];
}
