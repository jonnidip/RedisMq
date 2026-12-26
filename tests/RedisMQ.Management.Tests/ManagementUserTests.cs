using System.Net;
using System.Text.Json;
using RedisMQ.Broker.Server;
using Xunit;

namespace RedisMQ.Management.Tests;

public sealed class ManagementUserTests
{
    private const string Alice =
        """
        {"name":"alice","password":"pw","permissions":[{"vhost":"/","configure":".*","write":".*","read":".*"}]}
        """;

    private static CancellationToken Cancellation => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_new_user_is_created_and_listed_without_credentials()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using (HttpResponseMessage put = await PutUserAsync(client, Alice))
        {
            Assert.Equal(HttpStatusCode.Created, put.StatusCode);
        }

        using HttpResponseMessage response = await client.GetAsync("v1/users", Cancellation);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        string raw = await response.Content.ReadAsStringAsync(Cancellation);
        Assert.DoesNotContain("password", raw, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("pbkdf2", raw, StringComparison.OrdinalIgnoreCase);

        using JsonDocument body = JsonDocument.Parse(raw);
        JsonElement alice = FindUser(body.RootElement.GetProperty("users"), "alice");
        JsonElement permission = alice.GetProperty("permissions")[0];
        Assert.Equal("/", permission.GetProperty("vhost").GetString());
        Assert.Equal(".*", permission.GetProperty("configure").GetString());
    }

    [Fact]
    public async Task A_single_user_can_be_fetched_or_is_not_found()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using (HttpResponseMessage put = await PutUserAsync(client, Alice))
        {
            Assert.Equal(HttpStatusCode.Created, put.StatusCode);
        }

        using HttpResponseMessage found =
            await client.GetAsync("v1/users?name=alice", Cancellation);
        Assert.Equal(HttpStatusCode.OK, found.StatusCode);
        using JsonDocument body =
            await TestManagementHost.ReadJsonAsync(found, Cancellation);
        Assert.Equal("alice", body.RootElement.GetProperty("name").GetString());

        using HttpResponseMessage missing =
            await client.GetAsync("v1/users?name=nobody", Cancellation);
        Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
    }

    [Fact]
    public async Task A_second_put_with_a_hashed_password_replaces_the_user()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using (HttpResponseMessage create = await PutUserAsync(client, Alice))
        {
            Assert.Equal(HttpStatusCode.Created, create.StatusCode);
        }

        string hash = BrokerPassword.Hash("replacement");
        using HttpResponseMessage replace = await PutUserAsync(
            client,
            JsonSerializer.Serialize(new
            {
                name = "alice",
                passwordHash = hash,
                permissions = new[]
                {
                    new { vhost = "/", configure = "", write = "orders.*", read = "orders.*" },
                },
            }));

        Assert.Equal(HttpStatusCode.OK, replace.StatusCode);

        using HttpResponseMessage response = await client.GetAsync("v1/users", Cancellation);
        string raw = await response.Content.ReadAsStringAsync(Cancellation);
        Assert.DoesNotContain(hash, raw, StringComparison.Ordinal);
        Assert.DoesNotContain("password", raw, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task A_user_can_be_deleted_once()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using (HttpResponseMessage put = await PutUserAsync(client, Alice))
        {
            Assert.Equal(HttpStatusCode.Created, put.StatusCode);
        }

        using HttpResponseMessage delete =
            await client.DeleteAsync("v1/users?name=alice", Cancellation);
        Assert.Equal(HttpStatusCode.NoContent, delete.StatusCode);

        using HttpResponseMessage repeat =
            await client.DeleteAsync("v1/users?name=alice", Cancellation);
        Assert.Equal(HttpStatusCode.NotFound, repeat.StatusCode);
    }

    [Fact]
    public async Task Both_credential_forms_are_refused_without_changing_the_user()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using (HttpResponseMessage put = await PutUserAsync(client, Alice))
        {
            Assert.Equal(HttpStatusCode.Created, put.StatusCode);
        }

        using HttpResponseMessage response = await PutUserAsync(
            client,
            JsonSerializer.Serialize(new
            {
                name = "alice",
                password = "pw",
                passwordHash = BrokerPassword.Hash("other"),
            }));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        BrokerUser? user = host.Broker.Accounts.FindUser("alice");
        Assert.NotNull(user);
        Assert.Equal("pw", user.Password);
        Assert.Null(user.PasswordHash);
    }

    [Fact]
    public async Task An_invalid_permission_regex_is_refused_without_changing_the_user()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using (HttpResponseMessage put = await PutUserAsync(client, Alice))
        {
            Assert.Equal(HttpStatusCode.Created, put.StatusCode);
        }

        using HttpResponseMessage response = await PutUserAsync(
            client,
            """
            {"name":"alice","password":"rotated","permissions":[{"vhost":"/","configure":"[","write":".*","read":".*"}]}
            """);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        BrokerUser? user = host.Broker.Accounts.FindUser("alice");
        Assert.NotNull(user);
        Assert.Equal("pw", user.Password);
    }

    [Fact]
    public async Task A_user_without_a_name_is_refused()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response =
            await PutUserAsync(client, """{"password":"pw"}""");

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);

        using HttpResponseMessage list = await client.GetAsync("v1/users", Cancellation);
        using JsonDocument body =
            await TestManagementHost.ReadJsonAsync(list, Cancellation);
        Assert.DoesNotContain(
            body.RootElement.GetProperty("users").EnumerateArray(),
            user => user.GetProperty("name").GetString() == "alice");
    }

    [Theory]
    [InlineData("""{"name":"bob","password":"pw","permissions":[{"vhost":"/"}]}""")]
    [InlineData("""{"name":"bob","password":"pw","permissions":[null]}""")]
    [InlineData("""{"name":"bob","password":"pw","permissions":[{"vhost":null,"configure":".*","write":".*","read":".*"}]}""")]
    [InlineData("""{"name":"bob","password":"pw","permissions":[{"vhost":"/","configure":null,"write":".*","read":".*"}]}""")]
    public async Task A_malformed_permission_is_refused(string json)
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await PutUserAsync(client, json);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Null(host.Broker.Accounts.FindUser("bob"));
    }

    [Fact]
    public async Task Permissions_can_change_without_resetting_the_credential()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using (HttpResponseMessage create = await PutUserAsync(client, Alice))
        {
            Assert.Equal(HttpStatusCode.Created, create.StatusCode);
        }

        using HttpResponseMessage replace = await PutUserAsync(
            client,
            """
            {"name":"alice","permissions":[{"vhost":"/","configure":"","write":"orders.*","read":".*"}]}
            """);

        Assert.Equal(HttpStatusCode.OK, replace.StatusCode);
        BrokerUser? user = host.Broker.Accounts.FindUser("alice");
        Assert.NotNull(user);
        Assert.Equal("pw", user.Password);
        Assert.Null(user.PasswordHash);
        Assert.Equal("orders.*", user.Permissions![0].Write);
    }

    [Theory]
    [InlineData("")]
    [InlineData("not json")]
    [InlineData("null")]
    [InlineData("[]")]
    public async Task A_malformed_user_put_is_refused(string json)
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await PutUserAsync(client, json);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal(["guest"], host.Broker.Accounts.Users.Select(user => user.Name));
    }

    [Fact]
    public async Task Deleting_a_user_without_a_name_is_refused()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage missing =
            await client.DeleteAsync("v1/users", Cancellation);
        using HttpResponseMessage empty =
            await client.DeleteAsync("v1/users?name=", Cancellation);

        Assert.Equal(HttpStatusCode.BadRequest, missing.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, empty.StatusCode);
        Assert.NotNull(host.Broker.Accounts.FindUser("guest"));
    }

    [Fact]
    public async Task A_new_user_without_a_credential_is_refused()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await PutUserAsync(
            client,
            """
            {"name":"bob","permissions":[{"vhost":"/","configure":".*","write":".*","read":".*"}]}
            """);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Null(host.Broker.Accounts.FindUser("bob"));
    }

    private static Task<HttpResponseMessage> PutUserAsync(HttpClient client, string json) =>
        client.PutAsync("v1/users", TestManagementHost.Json(json), Cancellation);

    private static JsonElement FindUser(JsonElement users, string name) =>
        users.EnumerateArray().Single(user => user.GetProperty("name").GetString() == name);
}
