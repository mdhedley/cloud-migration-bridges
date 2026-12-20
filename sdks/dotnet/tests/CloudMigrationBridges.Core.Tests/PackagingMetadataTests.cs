#nullable enable

using System.Xml.Linq;
using Xunit;

namespace CloudMigrationBridges.Core.Tests;

public sealed class PackagingMetadataTests
{
    private static readonly string[] WrapperProjects =
    [
        "CloudMigrationBridges.Aws.DynamoDb",
        "CloudMigrationBridges.Aws.S3Advanced",
        "CloudMigrationBridges.Aws.SqsSns",
        "CloudMigrationBridges.Azure.BlobStorage",
        "CloudMigrationBridges.Azure.Cosmos",
        "CloudMigrationBridges.Azure.ServiceBus",
        "CloudMigrationBridges.SecretsConfigKms",
    ];

    private static string FindDotnetRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null)
        {
            if (File.Exists(Path.Combine(dir.FullName, "Directory.Build.props")))
            {
                return dir.FullName;
            }
            dir = dir.Parent;
        }
        throw new InvalidOperationException("Could not locate sdks/dotnet/Directory.Build.props");
    }

    [Fact]
    public void DirectoryBuildPropsAndCoreCsprojAlignAtVersion060OrHigher()
    {
        var dotnetRoot = FindDotnetRoot();
        var propsDoc = XDocument.Load(Path.Combine(dotnetRoot, "Directory.Build.props"));
        var propsVersion = propsDoc.Root?.Element("PropertyGroup")?.Element("Version")?.Value.Trim();
        Assert.False(string.IsNullOrWhiteSpace(propsVersion));

        var parsed = Version.Parse(propsVersion!);
        Assert.True(
            parsed.Major > 0 || parsed.Minor >= 6,
            $"Expected .NET SDK version >= 0.6.0, found {propsVersion}");

        var coreCsprojPath = Path.Combine(
            dotnetRoot,
            "src",
            "CloudMigrationBridges.Core",
            "CloudMigrationBridges.Core.csproj");
        var coreDoc = XDocument.Load(coreCsprojPath);
        var coreVersion = coreDoc.Root?.Element("PropertyGroup")?.Element("Version")?.Value.Trim();
        if (!string.IsNullOrWhiteSpace(coreVersion))
        {
            Assert.Equal(propsVersion, coreVersion);
        }

        foreach (var wrapper in WrapperProjects)
        {
            var wrapperPath = Path.Combine(dotnetRoot, "src", wrapper, $"{wrapper}.csproj");
            var wrapperDoc = XDocument.Load(wrapperPath);
            var hasCoreRef = wrapperDoc
                .Descendants("ProjectReference")
                .Any(el => (el.Attribute("Include")?.Value ?? string.Empty)
                    .EndsWith("CloudMigrationBridges.Core.csproj", StringComparison.Ordinal));
            Assert.True(hasCoreRef, $"{wrapper}.csproj must reference CloudMigrationBridges.Core.csproj");
        }
    }
}
