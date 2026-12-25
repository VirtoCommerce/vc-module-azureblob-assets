using System;
using System.IO;
using System.Net;
using System.Threading.Tasks;
using Microsoft.Extensions.Options;
using Moq;
using VirtoCommerce.AssetsModule.Core.Assets;
using VirtoCommerce.AssetsModule.Core.Services;
using VirtoCommerce.AzureBlobAssetsModule.Core;
using VirtoCommerce.Platform.Core.Exceptions;
using Xunit;

namespace VirtoCommerce.AzureBlobAssetsModule.Tests;

/// <summary>
/// VCST-6016 (Defect 5): Move/Copy must reject a destination prefix nested beneath the
/// source. The source's blobs and their targets overlap, so a target may be a source that a
/// move deletes at the same time, and what the move leaves would depend on which copy runs first.
/// A blob url must not reach outside the container it names through a "." or ".." segment.
/// </summary>
public class AzureBlobProviderSecurityTests
{
    [Fact]
    public async Task CopyAsync_WhenDestinationNestedUnderSource_ThrowsPlatformException()
    {
        var provider = CreateProvider();

        await Assert.ThrowsAsync<PlatformException>(() =>
            provider.CopyAsync("mycontainer/data/", "mycontainer/data/nested/"));
    }

    [Fact]
    public async Task MoveAsyncPublic_WhenDestinationNestedUnderSource_ThrowsPlatformException()
    {
        var provider = CreateProvider();

        await Assert.ThrowsAsync<PlatformException>(() =>
            provider.MoveAsyncPublic("mycontainer/data/", "mycontainer/data/nested/"));
    }

    // Fast, offline predicate coverage (no network): pins the nesting rule, including that Azure
    // blob names are case-sensitive so a case-only difference is NOT a nested path.
    [Theory]
    [InlineData("data/", "data/nested/", true)]        // destination nested beneath source
    [InlineData("data", "data/nested", true)]          // same, without trailing delimiters
    [InlineData("data/", "data-copy/", false)]         // sibling sharing the string prefix
    [InlineData("data/", "other/", false)]             // unrelated destination
    [InlineData("data/", "data/", false)]              // same location - not an amplification
    [InlineData("Photos/", "photos/backup/", false)]   // case differs - distinct blobs, not nested
    [InlineData("", "data/nested/", false)]            // missing source prefix
    [InlineData("data/", "", false)]                   // missing destination prefix
    public void IsDestinationNestedInSource_ReturnsExpected(string source, string destination, bool expected)
    {
        Assert.Equal(expected, AzureBlobProvider.IsDestinationNestedInSource(source, destination));
    }

    // A "." or ".." segment in a blob url leaves the container it names: the request uri is normalized, so container
    // "c" with blob "x/../../other/s.csv" becomes a request for "/other/s.csv". The url is refused before any request,
    // whether the segment is written out, percent-encoded, or the container itself.
    public static TheoryData<string> DotSegmentUrls =>
    [
        "c/x/../../other/s.csv",
        "/c/x/../../other/s.csv",
        "c/x/%2e%2e/%2E%2E/other/s.csv",
        "https://account.blob.core.windows.net/c/x/%2e%2e/%2e%2e/other/s.csv",
        // Decoded once, the path names segments "%2e%2e", which are refused as well rather than taken as names
        "https://account.blob.core.windows.net/c/x/%252e%252e/%252e%252e/other/s.csv",
        // The path of an absolute url is decoded before it is split, so this names container ".."
        "https://account.blob.core.windows.net/..%2Fother/s.csv",
        // An absolute url that is not well-formed, where System.Uri turns "\" into "/"
        "https://account.blob.core.windows.net/c/x/..\\..\\other/s.csv",
        "https://account.blob.core.windows.net/c/x/../../other/my file.csv",
        // Uri trims the whitespace at the end of a url, and then resolves the segment
        "https://account.blob.core.windows.net/c/x/y/.. ",
        "https://account.blob.core.windows.net/c/x/y/..\t",
        "c/./s.csv",
        "../other/s.csv",
        "./c/s.csv",
    ];

    [Theory]
    [MemberData(nameof(DotSegmentUrls))]
    public Task OpenReadAsync_WhenUrlHasDotSegment_ThrowsBeforeAnyRequest(string url)
    {
        return AssertRefusedBeforeAnyRequest(provider => provider.OpenReadAsync(url));
    }

    [Theory]
    [MemberData(nameof(DotSegmentUrls))]
    public Task OpenWriteAsync_WhenUrlHasDotSegment_ThrowsBeforeAnyRequest(string url)
    {
        return AssertRefusedBeforeAnyRequest(provider => provider.OpenWriteAsync(url));
    }

    [Theory]
    [MemberData(nameof(DotSegmentUrls))]
    public Task GetBlobInfoAsync_WhenUrlHasDotSegment_ThrowsBeforeAnyRequest(string url)
    {
        return AssertRefusedBeforeAnyRequest(provider => provider.GetBlobInfoAsync(url));
    }

    [Theory]
    [MemberData(nameof(DotSegmentUrls))]
    public Task RemoveAsync_WhenUrlHasDotSegment_ThrowsBeforeAnyRequest(string url)
    {
        return AssertRefusedBeforeAnyRequest(provider => provider.RemoveAsync([url]));
    }

    // A folder url goes through GetDirectoryPathFromUrl, where a dot segment encoded twice is caught only once the path
    // is decoded: the url as written shows %2e%2e
    public static TheoryData<string> DotSegmentFolderUrls =>
    [
        "c/x/../../other/",
        "c/x/%2e%2e/%2E%2E/other/",
        "c/x/%252e%252e/%252e%252e/other/",
        "https://account.blob.core.windows.net/c/x/%2e%2e/%2e%2e/other/",
        "https://account.blob.core.windows.net/c/x/%252e%252e/%252e%252e/other/",
    ];

    [Theory]
    [MemberData(nameof(DotSegmentFolderUrls))]
    public Task RemoveAsync_WhenFolderUrlHasDotSegment_ThrowsBeforeAnyRequest(string url)
    {
        return AssertRefusedBeforeAnyRequest(provider => provider.RemoveAsync([url]));
    }

    [Theory]
    [MemberData(nameof(DotSegmentFolderUrls))]
    public async Task SearchAsync_WhenFolderUrlHasDotSegment_ListsNothing(string url)
    {
        // The container is looked up before the folder's path is read, so a request may precede the refusal
        using var storage = new StubBlobService(HttpStatusCode.OK, errorCode: null);
        var provider = storage.CreateProvider();

        var exception = await Record.ExceptionAsync(() => provider.SearchAsync(url, keyword: null));

        Assert.IsType<ArgumentException>(exception);
        Assert.DoesNotContain(storage.RequestLines, x => x.Contains("comp=list", StringComparison.Ordinal));
    }

    // A listed name with a "." or ".." segment has no url: Uri resolves the segment, so "f/.." would be listed under the
    // url of folder "c/", and a folder "f/../" would make the whole listing throw. Listed by "/", a name in folder "f/"
    // holds no further "/" unless it is a folder.
    [Theory]
    [InlineData("f/..", null)]
    [InlineData("f/.", null)]
    [InlineData("f/%2e%2e", null)]
    [InlineData(null, "f/../")]
    [InlineData(null, "f/./")]
    public async Task SearchAsync_ListedNameWithDotSegment_IsLeftOut(string blobName, string folderPrefix)
    {
        using var storage = StubBlobService.Listing(blobName is null ? ["f/a.csv"] : ["f/a.csv", blobName], folderPrefix is null ? [] : [folderPrefix]);

        var result = await storage.CreateProvider(hostStyle: true).SearchAsync("c/f/", keyword: null);

        Assert.Equal("a.csv", Assert.Single(result.Results).Name);
    }

    [Theory]
    [InlineData("c/x/../../other")]
    [InlineData("c/x/%2e%2e/%2E%2E/other")]
    [InlineData("c/x/%252e%252e/%252e%252e/other")]
    public async Task CreateFolderAsync_WhenParentUrlHasDotSegment_SendsNoRequest(string parentUrl)
    {
        using var storage = new StubBlobService(HttpStatusCode.OK, errorCode: null);
        var provider = storage.CreateProvider();

        var exception = await Record.ExceptionAsync(() => provider.CreateFolderAsync(new BlobFolder { ParentUrl = parentUrl, Name = "new" }));

        Assert.IsType<ArgumentException>(exception);
        Assert.Empty(storage.RequestLines);
    }

    // The SDK drops a trailing "/" from a blob name: "f/a.exe/" passes a list of refused extensions, and "f/a.exe" would be
    // written. An absolute url's path is decoded before it is split, so its last "/" reads as a folder url's.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OpenWriteAsync_NameEndingWithAnEncodedDelimiter_ThrowsBeforeAnyRequest(bool absolute)
    {
        using var storage = new StubBlobService(HttpStatusCode.OK, errorCode: null);
        var provider = storage.CreateProvider(hostStyle: true, isExtensionAllowed: x => Path.GetExtension(x) != ".exe");
        var url = absolute ? $"{storage.HostStyleBlobEndpoint}/c/f/a.exe%2F%2F" : "c/f/a.exe%2F";

        await Assert.ThrowsAsync<ArgumentException>(() => provider.OpenWriteAsync(url));

        Assert.Empty(storage.RequestLines);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MoveAsync_ToANameEndingWithAnEncodedDelimiter_ThrowsBeforeAnyRequest(bool isCopy)
    {
        using var storage = StubBlobService.Storing(["f/a.csv"]);
        var provider = storage.CreateProvider(hostStyle: true, isExtensionAllowed: x => Path.GetExtension(x) != ".exe");

        await Assert.ThrowsAsync<ArgumentException>(() => isCopy ? provider.CopyAsync("c/f/a.csv", "c/f/a.exe%2F") : provider.MoveAsyncPublic("c/f/a.csv", "c/f/a.exe%2F"));

        Assert.Empty(storage.RequestLines);
    }

    // The SDK turns a "\" in a container name into a delimiter, and an empty name addresses the account
    [Theory]
    [InlineData("/c%5Cx")]
    [InlineData("/c%5Cx/a.csv")]
    [InlineData("//f/a.csv")]
    [InlineData("/C/a.csv")]
    public async Task RemoveAsync_UrlNamingNoValidContainer_ThrowsBeforeAnyRequest(string path)
    {
        using var storage = new StubBlobService(HttpStatusCode.OK, errorCode: null);

        await Assert.ThrowsAsync<ArgumentException>(() => storage.CreateProvider(hostStyle: true).RemoveAsync([storage.HostStyleBlobEndpoint + path]));

        Assert.Empty(storage.RequestLines);
    }

    [Fact]
    public async Task GetBlobInfoAsync_UrlNamingNoValidContainer_ThrowsBeforeAnyRequest()
    {
        using var storage = new StubBlobService(HttpStatusCode.OK, errorCode: null);

        await Assert.ThrowsAsync<ArgumentException>(() => storage.CreateProvider(hostStyle: true).GetBlobInfoAsync($"{storage.HostStyleBlobEndpoint}/c%5Cx/a.csv"));

        Assert.Empty(storage.RequestLines);
    }

    // The name is read once it is combined with the parent: a container would be created for a folder then refused
    [Fact]
    public async Task CreateFolderAsync_NameWithDotSegment_CreatesNoContainer()
    {
        using var storage = new StubBlobService(HttpStatusCode.NotFound, "ContainerNotFound");
        var provider = storage.CreateProvider();

        var exception = await Record.ExceptionAsync(() => provider.CreateFolderAsync(new BlobFolder { ParentUrl = "c/", Name = "x%2F.." }));

        Assert.IsType<ArgumentException>(exception);
        Assert.Empty(storage.RequestLines);
    }

    [Fact]
    public Task RemoveAsync_WhenAnyUrlHasDotSegment_DeletesNothing()
    {
        return AssertRefusedBeforeAnyRequest(provider => provider.RemoveAsync(["c/kept.csv", "c/x/../../other/s.csv"]));
    }

    [Theory]
    [MemberData(nameof(DotSegmentUrls))]
    public Task CopyAsync_WhenSourceHasDotSegment_ThrowsBeforeAnyRequest(string url)
    {
        return AssertRefusedBeforeAnyRequest(provider => provider.CopyAsync(url, "c/copy.csv"));
    }

    [Theory]
    [MemberData(nameof(DotSegmentUrls))]
    public Task CopyAsync_WhenDestinationHasDotSegment_ThrowsBeforeAnyRequest(string url)
    {
        return AssertRefusedBeforeAnyRequest(provider => provider.CopyAsync("c/s.csv", url));
    }

    [Theory]
    [MemberData(nameof(DotSegmentUrls))]
    public Task MoveAsyncPublic_WhenDestinationHasDotSegment_ThrowsBeforeAnyRequest(string url)
    {
        return AssertRefusedBeforeAnyRequest(provider => provider.MoveAsyncPublic("c/s.csv", url));
    }

    [Theory]
    [InlineData("c/x/..data/s.csv")]
    [InlineData("c/x/data../s.csv")]
    [InlineData("c/x/.keep")]
    [InlineData("c/x/.../s.csv")]
    public async Task GetBlobInfoAsync_WhenDotsArePartOfAName_SendsTheRequest(string url)
    {
        using var storage = new StubBlobService(HttpStatusCode.NotFound, "BlobNotFound");
        var provider = storage.CreateProvider();

        Assert.Null(await provider.GetBlobInfoAsync(url));
        Assert.Single(storage.RequestLines);
    }

    private static async Task AssertRefusedBeforeAnyRequest(Func<AzureBlobProvider, Task> operation)
    {
        using var storage = new StubBlobService(HttpStatusCode.NotFound, "BlobNotFound");
        var provider = storage.CreateProvider();

        var exception = await Record.ExceptionAsync(() => operation(provider));

        Assert.Empty(storage.RequestLines);
        Assert.IsType<ArgumentException>(exception);
    }

    private static AzureBlobProvider CreateProvider()
    {
        var options = new AzureBlobOptions
        {
            // Points at the local emulator; the guard rejects the request before any I/O.
            ConnectionString = "UseDevelopmentStorage=true",
            AllowBlobPublicAccess = true,
        };

        var mockFileExtensionService = new Mock<IFileExtensionService>();
        mockFileExtensionService
            .Setup(service => service.IsExtensionAllowedAsync(It.IsAny<string>()))
            .ReturnsAsync(true);

        return new AzureBlobProvider(Options.Create(options), mockFileExtensionService.Object, eventPublisher: null);
    }
}
