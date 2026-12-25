using System;
using System.Linq;
using System.Net;
using System.Threading.Tasks;
using Azure;
using Microsoft.Extensions.Options;
using Moq;
using VirtoCommerce.AssetsModule.Core.Assets;
using VirtoCommerce.AssetsModule.Core.Services;
using VirtoCommerce.AzureBlobAssetsModule.Core;
using Xunit;

namespace VirtoCommerce.AzureBlobAssetsModule.Tests;

// The Admin UI sends a folder's public (CDN) Url back as ParentUrl; the subfolder must land in that container.
public class AzureBlobProviderCreateFolderTests
{
    public static TheoryData<string, string> PublicParentUrls => new()
    {
        { "https://cdn.example.net", "https://cdn.example.net/container" },
        { "https://cdn.example.net/", "https://cdn.example.net/container/" },
        { "https://cdn.example.net/assets", "https://cdn.example.net/assets/container" },
        { "https://cdn.example.net/assets/?sv=2024&sig=abc", "https://cdn.example.net/assets/container?sv=2024&sig=abc" },
        // A PublicUrl (or CdnUrl) without a scheme takes the blob service's: http for the stub, https for an Azure account
        { "cdn.example.net", "http://cdn.example.net/container" },
    };

    public static TheoryData<string, string> ForeignParentUrls => new()
    {
        { null, "https://other.example.net/container" },
        { "https://cdn.example.net", "https://other.example.net/container" },
        { "https://cdn.example.net/assets", "https://cdn.example.net/container" },
        // The scheme is part of the match: the configured PublicUrl is https
        { "https://cdn.example.net", "http://cdn.example.net/container" },
    };

    [Theory]
    [MemberData(nameof(PublicParentUrls))]
    public async Task CreateFolderAsync_WhenParentUrlIsOnPublicUrl_CreatesFolderInParentContainer(string publicUrl, string parentUrl)
    {
        using var storage = new StubBlobService(HttpStatusCode.OK, errorCode: null);
        var provider = CreateProvider(storage.ConnectionString, publicUrl);

        await CreateFolderAsync(provider, parentUrl);

        AssertKeepFileUploadedTo(storage, "/devstoreaccount1/container/child/.keep");
    }

    // A blob name may start with a "/", which lists a folder named "" at the container's root. Combined with the name,
    // its url would lose the empty segment and the folder would be created at the root.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CreateFolderAsync_ParentUrlOfARootFolderNamedEmpty_ThrowsBeforeAnyRequest(bool absolute)
    {
        using var storage = new StubBlobService(HttpStatusCode.OK, errorCode: null);
        var provider = storage.CreateProvider(hostStyle: true);
        var parentUrl = absolute ? $"{storage.HostStyleBlobEndpoint}/c//" : "c//";

        await Assert.ThrowsAsync<ArgumentException>(() => provider.CreateFolderAsync(new BlobFolder { Name = "child", ParentUrl = parentUrl }));

        Assert.Empty(storage.RequestLines);
    }

    // "c/f//" is the folder a blob named "f//a.csv" is listed in: its empty segment is kept. A relative url may end with
    // a "\", which names folder "f" as a "/" would.
    [Theory]
    [InlineData("c/f//", "/c/f//child/.keep")]
    [InlineData("c/f\\", "/c/f/child/.keep")]
    [InlineData("c/f", "/c/f/child/.keep")]
    public async Task CreateFolderAsync_ParentUrlEndingWithDelimiters_CreatesTheFolderInThatParent(string parentUrl, string expectedKeepFile)
    {
        using var storage = new StubBlobService(HttpStatusCode.OK, errorCode: null);
        var provider = storage.CreateProvider(hostStyle: true);

        await CreateFolderAsync(provider, parentUrl);

        AssertKeepFileUploadedTo(storage, expectedKeepFile);
    }

    // Uri resolves the segments, encoded ones included, so the folder would be created in container "other"
    [Theory]
    [InlineData("/c/x/%2e%2e/%2e%2e/other")]
    [InlineData("/c/x/../../other")]
    public async Task CreateFolderAsync_ParentUrlWithDotSegments_ThrowsBeforeAnyRequest(string parentPath)
    {
        using var storage = new StubBlobService(HttpStatusCode.OK, errorCode: null);
        var provider = storage.CreateProvider(hostStyle: true);

        await Assert.ThrowsAsync<ArgumentException>(() => provider.CreateFolderAsync(new BlobFolder { Name = "child", ParentUrl = storage.HostStyleBlobEndpoint + parentPath }));

        Assert.Empty(storage.RequestLines);
    }

    [Fact]
    public async Task CreateFolderAsync_WhenParentUrlIsOnBlobHost_CreatesFolderInParentContainer()
    {
        using var storage = new StubBlobService(HttpStatusCode.OK, errorCode: null);
        // An Azure account endpoint is host-style: no account segment in the path, and a host the SDK does not read as an IP
        var blobHost = storage.BlobEndpoint.Replace("127.0.0.1", "localhost").Replace("/devstoreaccount1", "");
        var provider = CreateProvider(storage.ConnectionString.Replace(storage.BlobEndpoint, blobHost), "https://cdn.example.net");

        await CreateFolderAsync(provider, $"{blobHost}/container");

        AssertKeepFileUploadedTo(storage, "/container/child/.keep");
    }

    [Theory]
    [MemberData(nameof(ForeignParentUrls))]
    public async Task CreateFolderAsync_WhenParentUrlIsOnNeitherBase_ThrowsWithoutRequest(string publicUrl, string parentUrl)
    {
        using var storage = new StubBlobService(HttpStatusCode.OK, errorCode: null);
        var provider = CreateProvider(storage.ConnectionString, publicUrl);

        await Assert.ThrowsAsync<ArgumentException>(() => provider.CreateFolderAsync(new BlobFolder { Name = "child", ParentUrl = parentUrl }));

        Assert.Empty(storage.RequestLines);
    }

    private static async Task CreateFolderAsync(AzureBlobProvider provider, string parentUrl)
    {
        try
        {
            await provider.CreateFolderAsync(new BlobFolder { Name = "child", ParentUrl = parentUrl });
        }
        catch (RequestFailedException)
        {
            // The stub answers every request alike, so the upload may be refused; the request it sent is what counts
        }
    }

    // A fragment is no part of the path: the parent "…/c/f#x" is checked as the folder "f/", which the folder goes in
    [Fact]
    public async Task CreateFolderAsync_ParentUrlWithAFragment_CreatesTheFolderInThatParent()
    {
        using var storage = new StubBlobService(HttpStatusCode.OK, errorCode: null);

        await CreateFolderAsync(storage.CreateProvider(hostStyle: true), $"{storage.HostStyleBlobEndpoint}/c/f#x");

        AssertKeepFileUploadedTo(storage, "/c/f/child/.keep");
    }

    private static void AssertKeepFileUploadedTo(StubBlobService storage, string requestPath)
    {
        var upload = storage.RequestLines.SingleOrDefault(x => x.StartsWith("PUT "));

        Assert.NotNull(upload);
        Assert.StartsWith($"PUT {requestPath} ", upload);
    }

    private static AzureBlobProvider CreateProvider(string connectionString, string publicUrl)
    {
        var fileExtensionService = new Mock<IFileExtensionService>();
        var options = new AzureBlobOptions { ConnectionString = connectionString, PublicUrl = publicUrl };

        return new AzureBlobProvider(Options.Create(options), fileExtensionService.Object, eventPublisher: null);
    }
}
