using System;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Azure;
using Azure.Storage.Blobs;
using VirtoCommerce.AssetsModule.Core.Assets;
using VirtoCommerce.AzureBlobAssetsModule.Core;
using Xunit;
using BlobStates = Azure.Storage.Blobs.Models.BlobStates;
using BlobTraits = Azure.Storage.Blobs.Models.BlobTraits;

namespace VirtoCommerce.AzureBlobAssetsModule.Tests;

/// <summary>
/// A url the listing returns addresses the listed blob or folder in every operation that takes a url, in each form
/// the Assets blade sends back: the url on the blob service, the relative url, and the url on a public (CDN) base,
/// without a path, with one, and with one and a query.
/// The request expected is the one the SDK itself sends for the listed name.
/// </summary>
public class AzureBlobProviderRoundTripTests
{
    private const string PublicUrl = "https://cdn.example.net";
    private const string PublicUrlWithPath = "https://cdn.example.net/static";
    private const string PublicUrlWithPathAndQuery = "https://cdn.example.net/static?sv=2022-11-02&sig=c2ln";

    public enum UrlForm
    {
        Blob,
        Relative,
        Public,
        PublicWithPath,
        PublicWithPathAndQuery,
    }

    // Names a url reads otherwise ("%", "#", "?", "\", "+", a space), names ending with whitespace Uri trims from the end
    // of a url, a name Windows splits (":"), and names a url reads as they are
    private static readonly string[] _names =
    [
        "a b.csv",
        "report.csv ",
        "report.csv\t",
        "report.csv\r",
        "report.csv\n",
        "a+b.csv",
        "a%20b.csv",
        "a%2520b.csv",
        "a%2Fb.csv",
        "100%.csv",
        "a#b.csv",
        "a?b.csv",
        "a\\b.csv",
        "a:b.csv",
        "a&b=c;d.csv",
        "a(1)[2].csv",
        "a!$'*,@.csv",
        "\u00fc.csv",
    ];

    // At a container's root, a name with a ":" before any "/" may read as a url of its own scheme; "a:" may read as a drive
    private static readonly string[] _rootNames =
    [
        "a:b.csv",
        "Invoice:123.pdf",
        "javascript:alert(1)",
    ];

    public static TheoryData<string, UrlForm> NamesInEachForm()
    {
        var data = new TheoryData<string, UrlForm>();
        foreach (var name in _names)
        {
            foreach (var form in Enum.GetValues<UrlForm>())
            {
                data.Add(name, form);
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(NamesInEachForm))]
    public async Task GetBlobInfoAsync_ListedBlobUrl_RequestsTheListedBlob(string name, UrlForm form)
    {
        using var storage = StubBlobService.Listing([$"f/{name}"]);
        var url = await ListedBlobUrlAsync(storage, form);
        var expected = await SdkExistsRequestAsync(storage, $"f/{name}");

        await CreateProvider(storage, form).GetBlobInfoAsync(url);

        Assert.Equal(expected, Assert.Single(storage.RequestLines));
    }

    public static TheoryData<string, UrlForm> RootNamesInEachForm()
    {
        var data = new TheoryData<string, UrlForm>();
        foreach (var name in _rootNames)
        {
            foreach (var form in Enum.GetValues<UrlForm>())
            {
                data.Add(name, form);
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(RootNamesInEachForm))]
    public async Task GetBlobInfoAsync_ListedRootBlobUrl_RequestsTheListedBlob(string name, UrlForm form)
    {
        using var storage = StubBlobService.Listing([name]);
        var url = await ListedBlobUrlAsync(storage, form, "c/");
        var expected = await SdkExistsRequestAsync(storage, name);

        await CreateProvider(storage, form).GetBlobInfoAsync(url);

        Assert.Equal(expected, Assert.Single(storage.RequestLines));
    }

    [Theory]
    [MemberData(nameof(RootNamesInEachForm))]
    public async Task SearchAsync_ListedRootFolderUrl_ListsTheListedFolder(string name, UrlForm form)
    {
        using var storage = StubBlobService.Listing([], [$"{name}/"]);
        var url = await ListedFolderUrlAsync(storage, form, "c/");
        var expected = await SdkListRequestAsync(storage, $"{name}/", hierarchical: true);

        await CreateProvider(storage, form).SearchAsync(url, keyword: null);

        Assert.Equal(expected, storage.RequestLines.Last());
    }

    [Theory]
    [MemberData(nameof(RootNamesInEachForm))]
    public async Task SearchAsync_ParentUrlOfAFolderInARootFolder_ListsThatRootFolder(string name, UrlForm form)
    {
        using var storage = StubBlobService.Listing([], [$"{name}/s/"]);
        var provider = CreateProvider(storage, form);
        var listed = Assert.IsType<BlobFolder>(Assert.Single((await provider.SearchAsync($"c/{name}/", keyword: null)).Results));
        storage.RequestLines.Clear();
        var expected = await SdkListRequestAsync(storage, $"{name}/", hierarchical: true);

        await provider.SearchAsync(listed.ParentUrl, keyword: null);

        Assert.Equal(expected, storage.RequestLines.Last());
    }

    public static TheoryData<string> Names()
    {
        return new TheoryData<string>(_names);
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task SearchAsync_ListedBlobAndFolder_AreNamedAsTheyAreInTheStorage(string name)
    {
        using var storage = StubBlobService.Listing([$"f/{name}"], [$"f/{name}/"]);

        var result = await storage.CreateProvider(hostStyle: true).SearchAsync("c/f/", keyword: null);

        Assert.Equal(name, Assert.Single(result.Results.OfType<BlobInfo>()).Name);
        Assert.Equal(name, Assert.Single(result.Results.OfType<BlobFolder>()).Name);
    }

    // One blob, one url: vc-module-content keys a search document by the url GetBlobInfoAsync gives and deletes it by the
    // listed one, so with two urls the document of a deleted blob stayed in the index
    [Theory]
    [MemberData(nameof(NamesInEachForm))]
    public async Task GetBlobInfoAsync_ListedBlobUrl_AnswersWithTheUrlsItIsListedUnder(string name, UrlForm form)
    {
        using var storage = StubBlobService.ListingAndFinding([$"f/{name}"]);
        var provider = CreateProvider(storage, form);
        var listed = Assert.IsType<BlobInfo>(Assert.Single((await provider.SearchAsync("c/f/", keyword: null)).Results));

        var blobInfo = await provider.GetBlobInfoAsync(form == UrlForm.Relative ? listed.RelativeUrl : listed.Url);

        Assert.Equal(listed.Url, blobInfo.Url);
        Assert.Equal(listed.RelativeUrl, blobInfo.RelativeUrl);
    }

    // The url GetBlobInfoAsync answers with goes back to the provider as one the listing built
    [Theory]
    [MemberData(nameof(NamesInEachForm))]
    public async Task GetBlobInfoAsync_UrlItAnswersWith_RequestsTheSameBlob(string name, UrlForm form)
    {
        using var storage = new StubBlobService(_ => new StubResponse(HttpStatusCode.OK));
        var provider = CreateProvider(storage, form);
        var expected = await SdkExistsRequestAsync(storage, $"f/{name}");
        var blobInfo = await provider.GetBlobInfoAsync(form == UrlForm.Relative ? expected.Split(' ')[1] : $"{storage.HostStyleBlobEndpoint}{expected.Split(' ')[1]}");
        storage.RequestLines.Clear();

        await provider.GetBlobInfoAsync(form == UrlForm.Relative ? blobInfo.RelativeUrl : blobInfo.Url);

        Assert.Equal(name, blobInfo.Name);
        Assert.Equal(expected, Assert.Single(storage.RequestLines));
    }

    [Theory]
    [MemberData(nameof(NamesInEachForm))]
    public async Task OpenReadAsync_ListedBlobUrl_ReadsTheListedBlob(string name, UrlForm form)
    {
        using var storage = StubBlobService.Listing([$"f/{name}"]);
        var url = await ListedBlobUrlAsync(storage, form);
        var expected = PathOf(await SdkExistsRequestAsync(storage, $"f/{name}"));

        // The stub finds no blob, so the read fails after its request is sent
        await Assert.ThrowsAsync<RequestFailedException>(async () =>
        {
            await using var stream = await CreateProvider(storage, form).OpenReadAsync(url);
            stream.ReadByte();
        });

        Assert.Equal(expected, PathOf(storage.RequestLines.Last()));
    }

    [Theory]
    [MemberData(nameof(NamesInEachForm))]
    public async Task OpenWriteAsync_ListedBlobUrl_WritesTheListedBlob(string name, UrlForm form)
    {
        using var storage = StubBlobService.Listing([$"f/{name}"]);
        var url = await ListedBlobUrlAsync(storage, form);
        var expected = PathOf(await SdkExistsRequestAsync(storage, $"f/{name}"));

        // The stub finds no blob, so the commit of the written blocks fails after its request is sent
        await Assert.ThrowsAsync<RequestFailedException>(async () =>
        {
            await using var stream = await CreateProvider(storage, form).OpenWriteAsync(url);
        });

        Assert.Equal(expected, PathOf(storage.RequestLines.Last()));
    }

    [Theory]
    [MemberData(nameof(NamesInEachForm))]
    public async Task RemoveAsync_ListedBlobUrl_DeletesTheListedBlob(string name, UrlForm form)
    {
        using var storage = StubBlobService.Listing([$"f/{name}"]);
        var url = await ListedBlobUrlAsync(storage, form);
        var expected = (await SdkExistsRequestAsync(storage, $"f/{name}")).Replace("HEAD ", "DELETE ");

        await CreateProvider(storage, form).RemoveAsync([url]);

        Assert.Equal(expected, Assert.Single(storage.RequestLines));
    }

    // The move lists the source by its name, asks whether the target exists, then whether the source does; this
    // storage has neither, so it stops there
    [Theory]
    [MemberData(nameof(NamesInEachForm))]
    public async Task MoveAsyncPublic_ListedBlobUrl_MovesTheListedBlob(string name, UrlForm form)
    {
        using var storage = StubBlobService.Listing([$"f/{name}"]);
        var url = await ListedBlobUrlAsync(storage, form);
        var expectedListing = await SdkListRequestAsync(storage, $"f/{name}", hierarchical: false);
        var expectedSource = await SdkExistsRequestAsync(storage, $"f/{name}");

        await CreateProvider(storage, form).MoveAsyncPublic(url, "c/f/moved.csv");

        Assert.Equal([expectedListing, "HEAD /c/f/moved.csv HTTP/1.1", expectedSource], storage.RequestLines);
    }

    [Theory]
    [MemberData(nameof(NamesInEachForm))]
    public async Task GenerateSasUrl_ListedBlobUrl_SignsTheListedBlob(string name, UrlForm form)
    {
        using var storage = StubBlobService.Listing([$"f/{name}"]);
        var url = await ListedBlobUrlAsync(storage, form);
        var expected = await SdkExistsRequestAsync(storage, $"f/{name}");

        var signedUrl = CreateProvider(storage, form).GenerateSasUrl(url, TimeSpan.FromHours(1));

        Assert.Equal(expected, $"HEAD {new Uri(signedUrl).AbsolutePath} HTTP/1.1");
    }

    [Theory]
    [MemberData(nameof(NamesInEachForm))]
    public async Task SearchAsync_ListedFolderUrl_ListsTheListedFolder(string name, UrlForm form)
    {
        using var storage = StubBlobService.Listing([], [$"f/{name}/"]);
        var url = await ListedFolderUrlAsync(storage, form);
        var expected = await SdkListRequestAsync(storage, $"f/{name}/", hierarchical: true);

        await CreateProvider(storage, form).SearchAsync(url, keyword: null);

        Assert.Equal(expected, storage.RequestLines.Last());
    }

    [Theory]
    [MemberData(nameof(NamesInEachForm))]
    public async Task RemoveAsync_ListedFolderUrl_ListsTheListedFolder(string name, UrlForm form)
    {
        using var storage = StubBlobService.Listing([], [$"f/{name}/"]);
        var url = await ListedFolderUrlAsync(storage, form);
        var expected = await SdkListRequestAsync(storage, $"f/{name}/", hierarchical: false);

        await CreateProvider(storage, form).RemoveAsync([url]);

        Assert.Equal(expected, Assert.Single(storage.RequestLines));
    }

    [Theory]
    [MemberData(nameof(NamesInEachForm))]
    public async Task MoveAsyncPublic_ListedFolderUrl_ListsTheListedFolder(string name, UrlForm form)
    {
        using var storage = StubBlobService.Listing([], [$"f/{name}/"]);
        var url = await ListedFolderUrlAsync(storage, form);
        var expected = await SdkListRequestAsync(storage, $"f/{name}/", hierarchical: false);

        await CreateProvider(storage, form).MoveAsyncPublic(url, "c/moved/");

        Assert.Equal(expected, Assert.Single(storage.RequestLines));
    }

    [Theory]
    [MemberData(nameof(NamesInEachForm))]
    public async Task CreateFolderAsync_ListedFolderUrlAsParent_CreatesTheSubfolderInTheListedFolder(string name, UrlForm form)
    {
        using var storage = StubBlobService.Listing([], [$"f/{name}/"]);
        var url = await ListedFolderUrlAsync(storage, form);
        var expectedKeepFile = (await SdkExistsRequestAsync(storage, $"f/{name}/new/.keep")).Replace("HEAD ", "PUT ");

        // The stub finds no blob, so the upload of the ".keep" file fails after its request is sent
        await Assert.ThrowsAsync<RequestFailedException>(() => CreateProvider(storage, form).CreateFolderAsync(new BlobFolder { Name = "new", ParentUrl = url }));

        Assert.Equal(expectedKeepFile, storage.RequestLines.Last());
    }

    public static TheoryData<UrlForm> Forms()
    {
        return new TheoryData<UrlForm>(Enum.GetValues<UrlForm>());
    }

    // A blob name may start with a "/", which lists a folder named "" at the container's root. Read as the container,
    // its url would delete the whole container.
    [Theory]
    [MemberData(nameof(Forms))]
    public async Task RemoveAsync_ListedUrlOfARootFolderNamedEmpty_ThrowsBeforeAnyRequest(UrlForm form)
    {
        using var storage = StubBlobService.Listing([], ["/"]);
        var url = await ListedFolderUrlAsync(storage, form, "c/");

        await Assert.ThrowsAsync<ArgumentException>(() => CreateProvider(storage, form).RemoveAsync([url]));

        Assert.Empty(storage.RequestLines);
    }

    private static AzureBlobProvider CreateProvider(StubBlobService storage, UrlForm form)
    {
        var publicUrl = form switch
        {
            UrlForm.Public => PublicUrl,
            UrlForm.PublicWithPath => PublicUrlWithPath,
            UrlForm.PublicWithPathAndQuery => PublicUrlWithPathAndQuery,
            _ => null,
        };

        return storage.CreateProvider(hostStyle: true, publicUrl: publicUrl);
    }

    private static async Task<string> ListedBlobUrlAsync(StubBlobService storage, UrlForm form, string folderUrl = "c/f/")
    {
        var listed = Assert.IsType<BlobInfo>(Assert.Single((await CreateProvider(storage, form).SearchAsync(folderUrl, keyword: null)).Results));
        storage.RequestLines.Clear();

        return form == UrlForm.Relative ? listed.RelativeUrl : listed.Url;
    }

    private static async Task<string> ListedFolderUrlAsync(StubBlobService storage, UrlForm form, string folderUrl = "c/f/")
    {
        var listed = Assert.IsType<BlobFolder>(Assert.Single((await CreateProvider(storage, form).SearchAsync(folderUrl, keyword: null)).Results));
        storage.RequestLines.Clear();

        return form == UrlForm.Relative ? listed.RelativeUrl : listed.Url;
    }

    // The request line the SDK sends to ask whether the blob of this name exists
    private static async Task<string> SdkExistsRequestAsync(StubBlobService storage, string blobName)
    {
        await SdkContainer(storage).GetBlobClient(blobName).ExistsAsync();

        return TakeSingleRequest(storage);
    }

    // The request line the SDK sends to list the blobs under this prefix, as the provider lists them
    private static async Task<string> SdkListRequestAsync(StubBlobService storage, string prefix, bool hierarchical)
    {
        var container = SdkContainer(storage);
        if (hierarchical)
        {
            await foreach (var _ in container.GetBlobsByHierarchyAsync(BlobTraits.None, BlobStates.None, "/", prefix, CancellationToken.None))
            {
                break;
            }
        }
        else
        {
            await foreach (var _ in container.GetBlobsAsync(BlobTraits.None, BlobStates.None, prefix, CancellationToken.None))
            {
                break;
            }
        }

        return TakeSingleRequest(storage);
    }

    // The path of a request line, without its method, query and protocol
    private static string PathOf(string requestLine)
    {
        return requestLine.Split(' ')[1].Split('?')[0];
    }

    private static BlobContainerClient SdkContainer(StubBlobService storage)
    {
        return new BlobServiceClient(storage.HostStyleConnectionString).GetBlobContainerClient("c");
    }

    private static string TakeSingleRequest(StubBlobService storage)
    {
        var request = Assert.Single(storage.RequestLines);
        storage.RequestLines.Clear();

        return request;
    }
}
