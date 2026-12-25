using System;
using System.Threading.Tasks;
using Xunit;

namespace VirtoCommerce.AzureBlobAssetsModule.Tests;

/// <summary>
/// A "#" or "?" right after a "/" ends the path of a url where a blob name was to begin. <see cref="AzureBlobProvider.GetAbsoluteUrl"/>
/// escapes it, so its url names the blob; an absolute url saved with it unescaped is refused, since it would name the
/// folder or the container before it.
/// </summary>
public class AzureBlobProviderHashAndQueryTests
{
    private const string PublicUrlWithAToken = "http://cdn.example.com/static?token=abc";

    private static readonly string[] _connections = ["plain", "sas", "public"];

    private static readonly (string RelativeUrl, string RequestPath)[] _namesStartingWithAHashOrQuery =
    [
        ("c/f/?1.csv", "/c/f/%3F1.csv"),
        ("c/f/#1.csv", "/c/f/%231.csv"),
        ("c/?1.csv", "/c/%3F1.csv"),
        ("c/f/..?1.csv", "/c/f/..%3F1.csv"),
        ("c\\f\\?1.csv", "/c/f/%3F1.csv"),
        // Uri decodes a segment before it resolves it
        ("c/f/%2e%2e?1.csv", "/c/f/..%3F1.csv"),
        ("c/f/.%2E?1.csv", "/c/f/..%3F1.csv"),
        ("c/f/%2e?1.csv", "/c/f/.%3F1.csv"),
    ];

    public static TheoryData<string, string, string> NamesStartingWithAHashOrQuery()
    {
        var data = new TheoryData<string, string, string>();
        foreach (var connection in _connections)
        {
            foreach (var (relativeUrl, requestPath) in _namesStartingWithAHashOrQuery)
            {
                data.Add(connection, relativeUrl, requestPath);
            }
        }

        return data;
    }

    // Unescaped, the url would be that of the folder or the container, and a base url's query would replace "?1.csv"
    [Theory]
    [MemberData(nameof(NamesStartingWithAHashOrQuery))]
    public async Task RemoveAsync_UrlGetAbsoluteUrlGivesForANameStartingWithAHashOrQuery_DeletesThatBlob(string connection, string relativeUrl, string requestPath)
    {
        using var storage = StubBlobService.Listing(["f/a.csv"]);
        var provider = connection switch
        {
            "sas" => storage.CreateProvider(connectionString: storage.HostStyleSasConnectionString),
            "public" => storage.CreateProvider(hostStyle: true, publicUrl: PublicUrlWithAToken),
            _ => storage.CreateProvider(hostStyle: true),
        };

        await provider.RemoveAsync([provider.GetAbsoluteUrl(relativeUrl)]);

        var request = Assert.Single(storage.RequestLines);
        Assert.StartsWith("DELETE ", request, StringComparison.Ordinal);
        Assert.Equal(requestPath, request.Split(' ')[1].Split('?')[0]);
    }

    [Theory]
    [InlineData("c/f/a.csv?v=1", "/c/f/a.csv?v=1")]
    [InlineData("c/f/a#1.csv", "/c/f/a#1.csv")]
    [InlineData("c/f/?x=1", "/c/f/%3Fx=1")]
    public void GetAbsoluteUrl_HashOrQueryAfterAName_StartsTheQueryOrFragment(string relativeUrl, string path)
    {
        using var storage = StubBlobService.Listing([]);

        Assert.Equal(storage.HostStyleBlobEndpoint + path, storage.CreateProvider(hostStyle: true).GetAbsoluteUrl(relativeUrl));
    }

    // Saved before the name was escaped, or by the upload response of vc-module-assets before its PR 47
    [Theory]
    [InlineData("remove", "/c/f/#1.csv")]
    [InlineData("remove", "/c/#1.csv")]
    [InlineData("remove", "/c/f/..#note")]
    [InlineData("remove", "/c/f/?1.csv")]
    [InlineData("remove", "/c/f/?")]
    [InlineData("move", "/c/f/#1.csv")]
    [InlineData("info", "/c/f/?1.csv")]
    // An encoded "/" is a delimiter once the path is decoded
    [InlineData("remove", "/c/f%2F#1.csv")]
    [InlineData("move", "/c/f%2f?1.csv")]
    public async Task AbsoluteUrlWithAHashOrQueryRightAfterADelimiter_ThrowsBeforeAnyRequest(string operation, string path)
    {
        using var storage = StubBlobService.Storing(["f/a.csv"]);
        var provider = storage.CreateProvider(hostStyle: true);
        var url = storage.HostStyleBlobEndpoint + path;

        var exception = await Record.ExceptionAsync(() => operation switch
        {
            "remove" => provider.RemoveAsync([url]),
            "move" => provider.MoveAsyncPublic(url, "c/g/"),
            _ => provider.GetBlobInfoAsync(url),
        });

        Assert.IsType<ArgumentException>(exception);
        Assert.Empty(storage.RequestLines);
    }

    // Written out, the path of an absolute url runs on to the end of its fragment, which would hide the segment as "..#note"
    [Fact]
    public async Task RemoveAsync_DotSegmentBeforeAFragment_IsRefusedAsADotSegment()
    {
        using var storage = StubBlobService.Listing([]);

        var exception = await Assert.ThrowsAsync<ArgumentException>(() => storage.CreateProvider(hostStyle: true).RemoveAsync([$"{storage.HostStyleBlobEndpoint}/c/f/..#note"]));

        Assert.Contains("'.' or '..' segment", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RemoveAsync_FolderUrlWithThePublicUrlsToken_RemovesWhatIsInThatFolder()
    {
        using var storage = StubBlobService.Listing(["f/a.csv"]);

        await storage.CreateProvider(hostStyle: true, publicUrl: PublicUrlWithAToken).RemoveAsync(["http://cdn.example.com/static/c/f/?token=abc"]);

        Assert.Contains("DELETE /c/f/a.csv HTTP/1.1", storage.RequestLines);
    }

    [Fact]
    public async Task RemoveAsync_FileUrlWithAFragment_DeletesThatBlob()
    {
        using var storage = StubBlobService.Listing([]);

        await storage.CreateProvider(hostStyle: true).RemoveAsync([$"{storage.HostStyleBlobEndpoint}/c/f/a.csv#x"]);

        Assert.Equal("DELETE /c/f/a.csv HTTP/1.1", Assert.Single(storage.RequestLines));
    }
}
