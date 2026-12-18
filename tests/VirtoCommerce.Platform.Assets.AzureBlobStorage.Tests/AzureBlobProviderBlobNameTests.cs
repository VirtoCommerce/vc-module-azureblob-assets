using System;
using System.Linq;
using System.Net;
using System.Threading.Tasks;
using System.Xml.Linq;
using VirtoCommerce.AssetsModule.Core.Assets;
using Xunit;

namespace VirtoCommerce.AzureBlobAssetsModule.Tests;

/// <summary>
/// Which blob a url addresses. Azure Storage takes a backslash as part of a blob name, with "/" the only delimiter
/// (https://learn.microsoft.com/en-us/rest/api/storageservices/naming-and-referencing-containers--blobs--and-metadata:
/// "A blob name can contain any combination of characters"), so an encoded backslash stays in the name. A backslash
/// written out in a url is a separator, as it always was. A name the storage lists or a url decodes is a name, and is
/// never decoded again.
/// </summary>
public class AzureBlobProviderBlobNameTests
{
    private const string AccountUrl = "https://account.blob.core.windows.net";

    [Theory]
    [InlineData("https://account.blob.core.windows.net/c/f/a%5Cb.csv", "/devstoreaccount1/c/f/a%5Cb.csv")]
    [InlineData("https://account.blob.core.windows.net/c/f/a%5cb.csv", "/devstoreaccount1/c/f/a%5Cb.csv")]
    [InlineData("c/f/a%5Cb.csv", "/devstoreaccount1/c/f/a%5Cb.csv")]
    [InlineData("/c/f/a%5Cb.csv", "/devstoreaccount1/c/f/a%5Cb.csv")]
    [InlineData("c\\f\\a.csv", "/devstoreaccount1/c/f/a.csv")]
    // An absolute url need not be well-formed to be absolute: a space, a "\" or a bracket written out
    [InlineData("https://account.blob.core.windows.net/c/f/a b.csv", "/devstoreaccount1/c/f/a%20b.csv")]
    [InlineData("https://account.blob.core.windows.net/c/f\\a.csv", "/devstoreaccount1/c/f/a.csv")]
    [InlineData("https://account.blob.core.windows.net/c/f/a[1].csv", "/devstoreaccount1/c/f/a%5B1%5D.csv")]
    public async Task GetBlobInfoAsync_RequestsTheBlobTheUrlNames(string url, string expectedPath)
    {
        using var storage = new StubBlobService(HttpStatusCode.NotFound, "BlobNotFound");
        var provider = storage.CreateProvider();

        await provider.GetBlobInfoAsync(url);

        Assert.Equal($"HEAD {expectedPath} HTTP/1.1", Assert.Single(storage.RequestLines));
    }

    [Fact]
    public async Task CreateFolderAsync_WhenParentUrlIsAbsoluteWithSpace_RequestsWhatItsEncodedFormDoes()
    {
        using var storage = new StubBlobService(HttpStatusCode.NotFound, "ContainerNotFound");
        var provider = storage.CreateProvider();

        await Record.ExceptionAsync(() => provider.CreateFolderAsync(new BlobFolder { Name = "new", ParentUrl = $"{storage.BlobEndpoint}/c/my%20folder" }));
        var encodedFormRequests = storage.RequestLines.ToArray();
        storage.RequestLines.Clear();

        await Record.ExceptionAsync(() => provider.CreateFolderAsync(new BlobFolder { Name = "new", ParentUrl = $"{storage.BlobEndpoint}/c/my folder" }));

        Assert.NotEmpty(encodedFormRequests);
        Assert.Equal(encodedFormRequests, storage.RequestLines.ToArray());
    }

    [Theory]
    [InlineData("report%202024.csv", "/devstoreaccount1/c/f/report%25202024.csv")]
    [InlineData("a#1.csv", "/devstoreaccount1/c/f/a%231.csv")]
    [InlineData("a?1.csv", "/devstoreaccount1/c/f/a%3F1.csv")]
    [InlineData("a\\b.csv", "/devstoreaccount1/c/f/a%5Cb.csv")]
    public async Task SearchAsync_BlobNameAUrlWouldMisread_ListsUrlOfThatBlob(string name, string expectedPath)
    {
        using var storage = ListingStorage([$"f/{name}"]);
        var provider = storage.CreateProvider();

        var listed = Assert.IsType<BlobInfo>(Assert.Single((await provider.SearchAsync("c/f/", keyword: null)).Results));
        storage.RequestLines.Clear();
        await provider.GetBlobInfoAsync(OnAccount(storage, listed.Url));

        Assert.Equal($"HEAD {expectedPath} HTTP/1.1", Assert.Single(storage.RequestLines));
    }

    [Theory]
    [InlineData("a(1).csv", "a(1).csv")]
    [InlineData("a b.csv", "a%20b.csv")]
    public async Task SearchAsync_OrdinaryBlobName_KeepsItsListedUrl(string name, string expectedUrlName)
    {
        using var storage = ListingStorage([$"f/{name}"]);
        var provider = storage.CreateProvider();

        var listed = Assert.IsType<BlobInfo>(Assert.Single((await provider.SearchAsync("c/f/", keyword: null)).Results));

        Assert.Equal($"{storage.BlobEndpoint}/c/f/{expectedUrlName}", listed.Url);
    }

    [Fact]
    public async Task SearchAsync_BlobNameWithPercentEscape_NamesTheBlobAsItIs()
    {
        using var storage = ListingStorage(["f/report%202024.csv"]);
        var provider = storage.CreateProvider();

        var listed = Assert.IsType<BlobInfo>(Assert.Single((await provider.SearchAsync("c/f/", keyword: null)).Results));

        Assert.Equal("report%202024.csv", listed.Name);
    }

    [Fact]
    public async Task SearchAsync_FolderNameWithPercentEscape_ListsUrlsOfThatFolderAndItsParent()
    {
        using var storage = ListingStorage([], ["f%20x/s%20y/"]);
        var provider = storage.CreateProvider();

        var listed = Assert.IsType<BlobFolder>(Assert.Single((await provider.SearchAsync("c/f%2520x/", keyword: null)).Results));
        storage.RequestLines.Clear();
        await provider.SearchAsync(OnAccount(storage, listed.Url), keyword: null);

        Assert.Equal("s%20y", listed.Name);
        Assert.Equal($"{storage.BlobEndpoint}/c/f%2520x", listed.ParentUrl);
        Assert.Contains(storage.RequestLines, x => x.Contains($"prefix={Uri.EscapeDataString("f%20x/s%20y/")}", StringComparison.Ordinal));
    }

    [Fact]
    public async Task GetBlobInfoAsync_BlobNameWithPercentEscape_NamesTheBlobAsItIs()
    {
        using var storage = new StubBlobService(_ => new StubResponse(HttpStatusCode.OK));
        var provider = storage.CreateProvider();

        var blobInfo = await provider.GetBlobInfoAsync("c/f/a%2520b.csv");

        Assert.Equal("a%20b.csv", blobInfo.Name);
    }

    // The move asks whether the target exists, then whether the source does; this storage has neither, so it stops there
    [Theory]
    [InlineData(AccountUrl + "/c/f/a%2520b.csv", AccountUrl + "/c/f/new.csv", "f/a%20b.csv", "/devstoreaccount1/c/f/new.csv", "/devstoreaccount1/c/f/a%2520b.csv")]
    [InlineData("c/f/a%2520b.csv", "c/f/new.csv", "f/a%20b.csv", "/devstoreaccount1/c/f/new.csv", "/devstoreaccount1/c/f/a%2520b.csv")]
    [InlineData(AccountUrl + "/c/f/", AccountUrl + "/c/g/", "f/a%20b.csv", "/devstoreaccount1/c/g/a%2520b.csv", "/devstoreaccount1/c/f/a%2520b.csv")]
    public async Task MoveAsyncPublic_BlobNameWithPercentEscape_MovesThatBlob(string oldUrl, string newUrl, string listedName, string targetPath, string sourcePath)
    {
        using var storage = ListingStorage([listedName]);
        var provider = storage.CreateProvider();

        await provider.MoveAsyncPublic(oldUrl, newUrl);

        Assert.Equal([$"HEAD {targetPath} HTTP/1.1", $"HEAD {sourcePath} HTTP/1.1"], storage.RequestLines.Where(x => x.StartsWith("HEAD ", StringComparison.Ordinal)));
    }

    [Fact]
    public async Task CopyAsync_DestinationNamedWithAnEncodedDelimiter_WritesThatFolderAndNotOneInsideTheSource()
    {
        using var storage = ListingStorage(["foo/a.csv"]);
        var provider = storage.CreateProvider();

        await provider.CopyAsync($"{AccountUrl}/c/foo/", $"{AccountUrl}/c/foo%252Fbar/");

        Assert.Equal(["HEAD /devstoreaccount1/c/foo%252Fbar/a.csv HTTP/1.1", "HEAD /devstoreaccount1/c/foo/a.csv HTTP/1.1"], storage.RequestLines.Where(x => x.StartsWith("HEAD ", StringComparison.Ordinal)));
    }

    [Fact]
    public async Task MoveAsyncPublic_ListedNameWithDotSegment_ThrowsBeforeTouchingIt()
    {
        using var storage = ListingStorage(["f/../x.csv"]);
        var provider = storage.CreateProvider();

        await Assert.ThrowsAsync<ArgumentException>(() => provider.MoveAsyncPublic("c/f/", "c/g/"));

        Assert.DoesNotContain(storage.RequestLines, x => x.StartsWith("HEAD ", StringComparison.Ordinal));
    }

    [Fact]
    public async Task MoveAsyncPublic_WhenSourceIsAContainer_ThrowsBeforeAnyRequest()
    {
        using var storage = ListingStorage(["a.csv"]);
        var provider = storage.CreateProvider();

        await Assert.ThrowsAsync<ArgumentException>(() => provider.MoveAsyncPublic("c/", "c/sub/"));

        Assert.Empty(storage.RequestLines);
    }

    // The stub is path-style, so its account is the first segment of a url it lists. An Azure account is host-style,
    // with the container first, so the listed url goes back to the provider as one on such an account.
    private static string OnAccount(StubBlobService storage, string listedUrl)
    {
        return listedUrl.Replace(storage.BlobEndpoint, AccountUrl);
    }

    // Lists the given blobs and folders for any listing request, finds the container, and finds no blob
    private static StubBlobService ListingStorage(string[] blobNames, string[] folderPrefixes = null)
    {
        var listing = ListBlobsXml(blobNames, folderPrefixes ?? []);

        return new StubBlobService(x =>
        {
            if (x.Contains("comp=list", StringComparison.Ordinal))
            {
                return new StubResponse(HttpStatusCode.OK, Body: listing);
            }

            if (x.Contains("restype=container", StringComparison.Ordinal))
            {
                return new StubResponse(HttpStatusCode.OK);
            }

            return new StubResponse(HttpStatusCode.NotFound, "BlobNotFound");
        });
    }

    private static string ListBlobsXml(string[] blobNames, string[] folderPrefixes)
    {
        var blobs = blobNames.Select(x => new XElement("Blob",
            new XElement("Name", x),
            new XElement("Properties",
                new XElement("Creation-Time", StubBlobService.LastModified),
                new XElement("Last-Modified", StubBlobService.LastModified),
                new XElement("Etag", "0x1"),
                new XElement("Content-Length", 1),
                new XElement("BlobType", "BlockBlob"))));
        var folders = folderPrefixes.Select(x => new XElement("BlobPrefix", new XElement("Name", x)));

        return new XElement("EnumerationResults",
            new XAttribute("ServiceEndpoint", "http://localhost/"),
            new XAttribute("ContainerName", "c"),
            new XElement("Blobs", blobs.Concat(folders)),
            new XElement("NextMarker")).ToString();
    }
}
