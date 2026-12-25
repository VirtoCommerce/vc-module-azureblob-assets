using System;
using System.Linq;
using System.Threading.Tasks;
using VirtoCommerce.Platform.Core.Exceptions;
using Xunit;

namespace VirtoCommerce.AzureBlobAssetsModule.Tests;

/// <summary>
/// Which blobs a move, a copy and a removal take. <see cref="StubBlobService.Listing"/> lists every name it is given,
/// finds the container and finds no blob, so a move stops after asking whether each target and its source exist;
/// <see cref="StubBlobService.Storing"/> finds the blobs it lists, so a move copies and deletes them.
/// </summary>
public class AzureBlobProviderMoveAndRemoveTests
{
    private const string Token = "?sv=2022-11-02&sig=c2ln";

    [Fact]
    public async Task MoveAsyncPublic_FileUrl_TakesThatBlobAndTheBlobsUnderItButNotOneItsNameStarts()
    {
        using var storage = StubBlobService.Listing(["f/report.csv", "f/report.csv.bak", "f/report.csv/x.csv"]);

        await storage.CreateProvider(hostStyle: true).MoveAsyncPublic("c/f/report.csv", "c/f/archive.csv");

        Assert.Contains("HEAD /c/f/archive.csv HTTP/1.1", storage.RequestLines);
        Assert.Contains("HEAD /c/f/archive.csv/x.csv HTTP/1.1", storage.RequestLines);
        Assert.DoesNotContain(storage.RequestLines, x => x.Contains(".bak", StringComparison.Ordinal));
    }

    // vc-module-content creates a theme by copying "Themes/default" to "Themes/{store}/{name}"
    [Fact]
    public async Task CopyAsync_FolderUrlWithoutItsDelimiter_CopiesThatFolderButNotOneItsNameStarts()
    {
        using var storage = StubBlobService.Listing(["Themes/default/a.liquid", "Themes/default-dark/b.liquid"]);

        await storage.CreateProvider(hostStyle: true).CopyAsync("c/Themes/default", "c/Themes/s1/new");

        Assert.Contains("HEAD /c/Themes/s1/new/a.liquid HTTP/1.1", storage.RequestLines);
        Assert.DoesNotContain(storage.RequestLines, x => x.Contains("dark", StringComparison.Ordinal));
    }

    // With a SAS connection and no public url, the listed folder url carries the token
    [Fact]
    public async Task MoveAsyncPublic_FolderUrlWithAToken_ListsThatFolder()
    {
        using var storage = StubBlobService.Listing(["f/a.csv"]);

        await storage.CreateProvider(hostStyle: true).MoveAsyncPublic($"{storage.HostStyleBlobEndpoint}/c/f/{Token}", "c/g/");

        Assert.Contains(storage.RequestLines, x => x.Contains("prefix=f%2F", StringComparison.Ordinal));
        Assert.Contains("HEAD /c/g/a.csv HTTP/1.1", storage.RequestLines);
    }

    [Fact]
    public async Task RemoveAsync_FolderUrlWithAToken_RemovesWhatIsInThatFolder()
    {
        using var storage = StubBlobService.Listing(["f/a.csv"]);

        await storage.CreateProvider(hostStyle: true).RemoveAsync([$"{storage.HostStyleBlobEndpoint}/c/f/{Token}"]);

        Assert.Contains("DELETE /c/f/a.csv HTTP/1.1", storage.RequestLines);
        Assert.DoesNotContain("DELETE /c/f HTTP/1.1", storage.RequestLines);
    }

    // A blob the provider refuses, here one whose name holds an encoded dot segment, stops the move before the first copy
    [Fact]
    public async Task MoveAsyncPublic_FolderWithABlobItRefuses_MovesNothing()
    {
        using var storage = StubBlobService.Listing(["f/a.csv", "f/%2e%2e"]);

        await Assert.ThrowsAsync<ArgumentException>(() => storage.CreateProvider(hostStyle: true).MoveAsyncPublic("c/f/", "c/g/"));

        Assert.DoesNotContain(storage.RequestLines, x => x.StartsWith("HEAD ", StringComparison.Ordinal));
    }

    // Read as the other operations read it, a "#" or "?" in a relative url is part of the name
    [Theory]
    [InlineData("a#b.csv", "a%23b.csv")]
    [InlineData("a?b.csv", "a%3Fb.csv")]
    public async Task RemoveAsync_RelativeUrlWithAHashOrQuestionMark_DeletesThatBlob(string name, string requestName)
    {
        using var storage = StubBlobService.Listing([]);

        await storage.CreateProvider(hostStyle: true).RemoveAsync([$"c/f/{name}"]);

        Assert.Equal($"DELETE /c/f/{requestName} HTTP/1.1", Assert.Single(storage.RequestLines));
    }

    // A relative url splits at a "\" as at a "/"
    [Fact]
    public async Task MoveAsyncPublic_RelativeFolderUrlEndingWithABackslash_MovesThatFolder()
    {
        using var storage = StubBlobService.Listing(["f/a.csv"]);

        await storage.CreateProvider(hostStyle: true).MoveAsyncPublic("c/f\\", "c/g\\");

        Assert.Contains("HEAD /c/g/a.csv HTTP/1.1", storage.RequestLines);
        Assert.DoesNotContain(storage.RequestLines, x => x.Contains("%2F%2F", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SearchAsync_RelativeFolderUrlEndingWithABackslash_ListsThatFolder()
    {
        using var storage = StubBlobService.Listing(["f/a.csv"]);

        await storage.CreateProvider(hostStyle: true).SearchAsync("c/f\\", keyword: null);

        Assert.Contains(storage.RequestLines, x => x.Contains("prefix=f%2F", StringComparison.Ordinal));
        Assert.DoesNotContain(storage.RequestLines, x => x.Contains("%2F%2F", StringComparison.Ordinal));
    }

    // A blob name may start with a "/", which lists a folder named "" at the container's root
    [Fact]
    public async Task SearchAsync_RootFolderNamedEmpty_IsListed()
    {
        using var storage = StubBlobService.Listing([], ["/"]);

        var result = await storage.CreateProvider(hostStyle: true).SearchAsync("c/", keyword: null);

        Assert.Single(result.Results);
    }

    // The blobs are listed and written in the source's container
    [Theory]
    [InlineData("c/f/a.csv", "d/f/a.csv")]
    [InlineData("c/f/", "d/f/")]
    public async Task MoveAsyncPublic_DestinationInAnotherContainer_ThrowsBeforeAnyRequest(string oldUrl, string newUrl)
    {
        using var storage = StubBlobService.Listing(["f/a.csv"]);

        await Assert.ThrowsAsync<ArgumentException>(() => storage.CreateProvider(hostStyle: true).MoveAsyncPublic(oldUrl, newUrl));

        Assert.Empty(storage.RequestLines);
    }

    [Fact]
    public async Task CopyAsync_FileToAContainerUrl_ThrowsBeforeAnyRequest()
    {
        using var storage = StubBlobService.Listing(["f/a.csv"]);

        await Assert.ThrowsAsync<ArgumentException>(() => storage.CreateProvider(hostStyle: true).CopyAsync("c/f/a.csv", "c/"));

        Assert.Empty(storage.RequestLines);
    }

    // Moved there, the folder would land at the container's root, not in the folder named ""
    [Fact]
    public async Task MoveAsyncPublic_ToARootFolderNamedEmpty_ThrowsBeforeAnyRequest()
    {
        using var storage = StubBlobService.Listing(["f/a.csv"]);

        await Assert.ThrowsAsync<ArgumentException>(() => storage.CreateProvider(hostStyle: true).MoveAsyncPublic("c/f/", "c//"));

        Assert.Empty(storage.RequestLines);
    }

    // The second url is refused only once its path is decoded: "..%2Fother" names container ".."
    [Fact]
    public async Task RemoveAsync_UrlsOfWhichOneIsRefused_DeletesNothing()
    {
        using var storage = StubBlobService.Listing([]);

        await Assert.ThrowsAsync<ArgumentException>(() => storage.CreateProvider(hostStyle: true).RemoveAsync(["c/f/a.csv", $"{storage.HostStyleBlobEndpoint}/..%2Fother/s.csv"]));

        Assert.Empty(storage.RequestLines);
    }

    // A request uri is normalized, so the listed name would be deleted as "/other/x", in another container
    [Fact]
    public async Task RemoveAsync_FolderWithABlobItRefuses_DeletesNothing()
    {
        using var storage = StubBlobService.Listing(["f/a.csv", "f/../../other/x"]);

        await Assert.ThrowsAsync<ArgumentException>(() => storage.CreateProvider(hostStyle: true).RemoveAsync(["c/f/"]));

        Assert.DoesNotContain(storage.RequestLines, x => x.StartsWith("DELETE ", StringComparison.Ordinal));
    }

    [Fact]
    public async Task RemoveAsync_FolderAndItsContainer_DeletesTheBlobsBeforeTheContainer()
    {
        using var storage = StubBlobService.Storing(["f/a.csv"]);

        await storage.CreateProvider(hostStyle: true).RemoveAsync(["c/", "c/f/"]);

        Assert.Equal(["DELETE /c/f/a.csv HTTP/1.1", "DELETE /c?restype=container HTTP/1.1"], storage.RequestLines.Where(x => x.StartsWith("DELETE ", StringComparison.Ordinal)));
    }

    // VirtoCommerce 2.x marked a folder with a blob named "photos/". The SDK drops the "/", so the marker would be removed
    // or moved as the blob "photos" beside the folder.
    [Fact]
    public async Task RemoveAsync_FolderWithAMarkerEndingWithADelimiter_LeavesTheMarkerAndTheBlobBesideIt()
    {
        using var storage = StubBlobService.Storing(["photos", "photos/", "photos/a.jpg"]);

        await storage.CreateProvider(hostStyle: true).RemoveAsync(["c/photos/"]);

        Assert.Equal(["DELETE /c/photos/a.jpg HTTP/1.1"], storage.RequestLines.Where(x => x.StartsWith("DELETE ", StringComparison.Ordinal)));
    }

    [Fact]
    public async Task MoveAsyncPublic_FolderWithAMarkerEndingWithADelimiter_LeavesTheMarkerAndTheBlobBesideIt()
    {
        using var storage = StubBlobService.Storing(["photos", "photos/", "photos/a.jpg"]);

        await storage.CreateProvider(hostStyle: true).MoveAsyncPublic("c/photos/", "c/pics/");

        Assert.Equal(["/c/pics/a.jpg <- /c/photos/a.jpg"], storage.Copies);
        Assert.Equal(["DELETE /c/photos/a.jpg HTTP/1.1"], storage.RequestLines.Where(x => x.StartsWith("DELETE ", StringComparison.Ordinal)));
    }

    // The operation completes on a failed copy without throwing
    [Theory]
    [InlineData("failed")]
    [InlineData("aborted")]
    public async Task MoveAsyncPublic_CopyThatFails_ThrowsAndKeepsTheSource(string copyStatus)
    {
        using var storage = StubBlobService.Storing(["f/a.csv"], copyStatus);

        await Assert.ThrowsAsync<PlatformException>(() => storage.CreateProvider(hostStyle: true).MoveAsyncPublic("c/f/a.csv", "c/g/a.csv"));

        Assert.DoesNotContain(storage.RequestLines, x => x.StartsWith("DELETE ", StringComparison.Ordinal));
    }

    // A copy that failed leaves its target behind; a move repeated then copies over it rather than skipping the blob
    [Fact]
    public async Task MoveAsyncPublic_TargetThatAFailedCopyLeft_IsCopiedOver()
    {
        using var storage = StubBlobService.Storing(["f/a.csv", "g/a.csv"], failedCopies: ["g/a.csv"]);

        await storage.CreateProvider(hostStyle: true).MoveAsyncPublic("c/f/a.csv", "c/g/a.csv");

        Assert.Equal("/c/g/a.csv <- /c/f/a.csv", Assert.Single(storage.Copies));
        Assert.Contains("DELETE /c/f/a.csv HTTP/1.1", storage.RequestLines);
    }

    [Fact]
    public async Task MoveAsyncPublic_RepeatedAfterACopyThatFailed_CopiesAgainAndThrows()
    {
        using var storage = StubBlobService.Storing(["f/a.csv"], "failed");
        var provider = storage.CreateProvider(hostStyle: true);

        await Assert.ThrowsAsync<PlatformException>(() => provider.MoveAsyncPublic("c/f/a.csv", "c/g/a.csv"));
        await Assert.ThrowsAsync<PlatformException>(() => provider.MoveAsyncPublic("c/f/a.csv", "c/g/a.csv"));

        Assert.Equal(2, storage.Copies.Count);
    }

    [Fact]
    public async Task MoveAsyncPublic_TargetThatExists_IsSkippedWithItsSource()
    {
        using var storage = StubBlobService.Storing(["f/a.csv", "g/a.csv"]);

        await storage.CreateProvider(hostStyle: true).MoveAsyncPublic("c/f/a.csv", "c/g/a.csv");

        Assert.Empty(storage.Copies);
        Assert.DoesNotContain(storage.RequestLines, x => x.StartsWith("DELETE ", StringComparison.Ordinal));
    }

    // The SDK drops the leading "/" of the target "/g/a.csv", which is then the source: copied onto itself, the blob
    // would be deleted by the move
    [Fact]
    public async Task MoveAsyncPublic_ToItsOwnNameWithADoubledDelimiter_LeavesTheBlob()
    {
        using var storage = StubBlobService.Storing(["g/a.csv"], failedCopies: ["g/a.csv"]);

        await storage.CreateProvider(hostStyle: true).MoveAsyncPublic("c/g/a.csv", "c//g/a.csv");

        Assert.Empty(storage.Copies);
        Assert.DoesNotContain(storage.RequestLines, x => x.StartsWith("DELETE ", StringComparison.Ordinal));
    }

    // The SDK drops a leading "/": the listed "/x/a.csv" would be copied and deleted as "x/a.csv", and "c//a.csv", which
    // lists nothing, would succeed having moved nothing
    [Theory]
    [InlineData("c//x")]
    [InlineData("c//a.csv")]
    public async Task MoveAsyncPublic_FileUrlNamingABlobWithALeadingDelimiter_ThrowsBeforeAnyRequest(string url)
    {
        using var storage = StubBlobService.Storing(["/x/a.csv", "x/a.csv", "a.csv"]);

        await Assert.ThrowsAsync<ArgumentException>(() => storage.CreateProvider(hostStyle: true).MoveAsyncPublic(url, "c/y"));

        Assert.Empty(storage.RequestLines);
    }

    // The SDK writes "c//g/a.csv/b" to "g/a.csv/b", under the source
    [Fact]
    public async Task MoveAsyncPublic_DestinationUnderTheSourceOnceItsLeadingDelimiterIsDropped_ThrowsBeforeAnyRequest()
    {
        using var storage = StubBlobService.Storing(["g/a.csv"]);

        await Assert.ThrowsAsync<PlatformException>(() => storage.CreateProvider(hostStyle: true).MoveAsyncPublic("c/g/a.csv", "c//g/a.csv/b"));

        Assert.Empty(storage.RequestLines);
    }

    // Moved to the container's root, "f//a.csv" would land on "a.csv" with "f/a.csv"
    [Fact]
    public async Task MoveAsyncPublic_FolderWithAnEmptySegmentToTheContainersRoot_ThrowsBeforeAnyCopy()
    {
        using var storage = StubBlobService.Storing(["f/a.csv", "f//a.csv"]);

        await Assert.ThrowsAsync<ArgumentException>(() => storage.CreateProvider(hostStyle: true).MoveAsyncPublic("c/f/", "c/"));

        Assert.Empty(storage.Copies);
    }

    // A destination named with a doubled "/" is written without it, as on dev
    [Fact]
    public async Task CopyAsync_ToADestinationWithADoubledDelimiter_WritesTheNameWithoutIt()
    {
        using var storage = StubBlobService.Storing(["f/a.csv"]);

        await storage.CreateProvider(hostStyle: true).CopyAsync("c/f/a.csv", "c//g/a.csv");

        Assert.Equal("/c/g/a.csv <- /c/f/a.csv", Assert.Single(storage.Copies));
    }

    // Every name listed in the folder without a name starts with a "/", which the SDK drops: "c//x/" would remove or
    // move "x/a.csv" for the listed "/x/a.csv", and "c//" would list the container's root again
    [Theory]
    [InlineData("remove", "c//x/")]
    [InlineData("move", "c//x/")]
    [InlineData("search", "c//x/")]
    [InlineData("search", "c//")]
    public async Task FolderUrlInTheFolderWithoutAName_ThrowsBeforeAnyRequest(string operation, string url)
    {
        using var storage = StubBlobService.Storing(["/x/a.csv"]);
        var provider = storage.CreateProvider(hostStyle: true);

        var exception = await Record.ExceptionAsync(() => operation switch
        {
            "remove" => provider.RemoveAsync([url]),
            "move" => provider.MoveAsyncPublic(url, "c/y/"),
            _ => provider.SearchAsync(url, keyword: null),
        });

        Assert.IsType<ArgumentException>(exception);
        Assert.Empty(storage.RequestLines);
    }

    // A keyword "/" lists the blobs whose names start with a "/". Read by its url, "/a.csv" would be "a.csv".
    [Fact]
    public async Task SearchAsync_BlobNamedWithALeadingDelimiter_IsLeftOut()
    {
        using var storage = StubBlobService.Listing(["/a.csv"], ["/x/"]);

        var result = await storage.CreateProvider(hostStyle: true).SearchAsync("c/", keyword: "/");

        Assert.Equal(["x"], result.Results.Select(x => x.Name));
    }

    [Fact]
    public async Task MoveAsyncPublic_FolderUrl_CopiesEachBlobAndDeletesItsSource()
    {
        using var storage = StubBlobService.Storing(["f/a.csv", "f/s/b.csv"]);

        await storage.CreateProvider(hostStyle: true).MoveAsyncPublic("c/f/", "c/g/");

        Assert.Equal(["/c/g/a.csv <- /c/f/a.csv", "/c/g/s/b.csv <- /c/f/s/b.csv"], storage.Copies.Order());
        Assert.Equal(["DELETE /c/f/a.csv HTTP/1.1", "DELETE /c/f/s/b.csv HTTP/1.1"], storage.RequestLines.Where(x => x.StartsWith("DELETE ", StringComparison.Ordinal)).Order());
    }

    [Fact]
    public async Task CopyAsync_FileUrl_CopiesTheBlobAndKeepsItsSource()
    {
        using var storage = StubBlobService.Storing(["f/a.csv"]);

        await storage.CreateProvider(hostStyle: true).CopyAsync("c/f/a.csv", "c/f/b.csv");

        Assert.Equal("/c/f/b.csv <- /c/f/a.csv", Assert.Single(storage.Copies));
        Assert.DoesNotContain(storage.RequestLines, x => x.StartsWith("DELETE ", StringComparison.Ordinal));
    }

    // Every blob is checked before the first copy, so a refused one does not leave the move half done
    [Fact]
    public async Task MoveAsyncPublic_FolderWithAnExtensionRefused_CopiesNothing()
    {
        using var storage = StubBlobService.Storing(["f/a.csv", "f/b.exe"]);
        var provider = storage.CreateProvider(hostStyle: true, isExtensionAllowed: x => !x.EndsWith(".exe", StringComparison.Ordinal));

        await Assert.ThrowsAsync<PlatformException>(() => provider.MoveAsyncPublic("c/f/", "c/g/"));

        Assert.All(storage.RequestLines, x => Assert.Contains("comp=list", x, StringComparison.Ordinal));
    }

    // CreateFolderAsync writes ".keep" without asking, so its folder moves where ".keep" is not an allowed extension
    [Fact]
    public async Task MoveAsyncPublic_FolderWithItsMarkerWhereKeepIsNotAllowed_MovesTheMarker()
    {
        using var storage = StubBlobService.Storing(["f/.keep", "f/a.csv"]);
        var provider = storage.CreateProvider(hostStyle: true, isExtensionAllowed: x => !x.EndsWith(".keep", StringComparison.Ordinal));

        await provider.MoveAsyncPublic("c/f/", "c/g/");

        Assert.Contains("/c/g/.keep <- /c/f/.keep", storage.Copies);
    }

    // Only a marker that stays a marker: a file renamed to ".keep" is checked as under any other name
    [Fact]
    public async Task MoveAsyncPublic_FileRenamedToTheMarkerWhereKeepIsNotAllowed_Throws()
    {
        using var storage = StubBlobService.Storing(["f/a.csv"]);
        var provider = storage.CreateProvider(hostStyle: true, isExtensionAllowed: x => !x.EndsWith(".keep", StringComparison.Ordinal));

        await Assert.ThrowsAsync<PlatformException>(() => provider.MoveAsyncPublic("c/f/a.csv", "c/f/.keep"));

        Assert.Empty(storage.Copies);
    }

    // The urls are checked before a task is returned, so the call throws rather than the task it would return
    [Fact]
    public void MoveAsyncPublic_DotSegmentUrl_ThrowsFromTheCall()
    {
        using var storage = StubBlobService.Listing([]);
        var provider = storage.CreateProvider(hostStyle: true);

        var exception = Record.Exception(() => { _ = provider.MoveAsyncPublic("c/f/../../other/a.csv", "c/f/b.csv"); });

        Assert.IsType<ArgumentException>(exception);
    }

    [Fact]
    public void CopyAsync_DotSegmentUrl_ThrowsFromTheCall()
    {
        using var storage = StubBlobService.Listing([]);
        var provider = storage.CreateProvider(hostStyle: true);

        var exception = Record.Exception(() => { _ = provider.CopyAsync("c/f/a.csv", "c/f/../../other/b.csv"); });

        Assert.IsType<ArgumentException>(exception);
    }
}
