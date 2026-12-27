using System.Xml.Linq;
using Xunit;

namespace RedisMQ.Hosting.Tests;

/// <summary>
/// The Dockerfile restores before it copies the sources, so every project the sample
/// host reaches must be listed there by hand. A new ProjectReference that is not copied
/// fails the image build with NETSDK1004; this test fails first and names the project.
/// </summary>
public sealed class DockerfileTests
{
    [Fact]
    public void Dockerfile_copies_every_referenced_project_before_restore()
    {
        var root = FindRepositoryRoot();
        var lines = File.ReadAllLines(Path.Combine(root, "Dockerfile"));

        var restore = Array.FindIndex(
            lines,
            line => line.TrimStart().StartsWith("RUN dotnet restore", StringComparison.Ordinal));
        Assert.True(restore > 0, "The Dockerfile must COPY project files before 'dotnet restore'.");

        var preRestore = string.Join(
            "\n",
            lines.Take(restore).Select(line => line.Replace('\\', '/')));

        var referenced = ReferencedProjects(
            Path.Combine(root, "samples", "RedisMQ.Host", "RedisMQ.Host.csproj"),
            root);

        Assert.NotEmpty(referenced);
        foreach (var project in referenced)
        {
            Assert.Contains(project, preRestore, StringComparison.Ordinal);
        }
    }

    private static List<string> ReferencedProjects(string projectPath, string root)
    {
        var pending = new Queue<string>();
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var result = new List<string>();
        pending.Enqueue(Path.GetFullPath(projectPath));

        while (pending.Count > 0)
        {
            var current = pending.Dequeue();
            if (!seen.Add(current))
            {
                continue;
            }

            foreach (var reference in XDocument.Load(current).Descendants("ProjectReference"))
            {
                var include = reference.Attribute("Include")?.Value;
                if (include is null)
                {
                    continue;
                }

                // MSBuild writes Include with backslashes; on Unix those are ordinary
                // filename characters, so normalize before resolving.
                var resolved = Path.GetFullPath(
                    Path.Combine(Path.GetDirectoryName(current)!, include.Replace('\\', '/')));
                result.Add(Path.GetRelativePath(root, resolved).Replace('\\', '/'));
                pending.Enqueue(resolved);
            }
        }

        return result;
    }

    private static string FindRepositoryRoot()
    {
        DirectoryInfo? directory = new(AppContext.BaseDirectory);
        while (directory is not null)
        {
            if (File.Exists(Path.Combine(directory.FullName, "RedisMQ.sln")))
            {
                return directory.FullName;
            }

            directory = directory.Parent;
        }

        throw new InvalidOperationException(
            $"RedisMQ.sln was not found above '{AppContext.BaseDirectory}'.");
    }
}
