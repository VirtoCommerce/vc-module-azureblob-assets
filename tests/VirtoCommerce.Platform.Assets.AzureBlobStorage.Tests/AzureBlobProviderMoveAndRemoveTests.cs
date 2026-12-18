using System;
using System.Threading.Tasks;
using Xunit;

namespace VirtoCommerce.AzureBlobAssetsModule.Tests;

/// <summary>
/// Which blobs a move, a copy and a removal take: the stub lists every name it is given, finds the container and finds
/// no blob, so a move stops after asking whether each target and its source exist.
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
}
