using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Azure;
using Azure.Core;
using Azure.Core.Pipeline;
using Azure.Identity;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;
using Azure.Storage.Sas;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using VirtoCommerce.AssetsModule.Core.Assets;
using VirtoCommerce.AssetsModule.Core.Services;
using VirtoCommerce.AzureBlobAssetsModule.Core;
using VirtoCommerce.Platform.Core.Exceptions;
using Xunit;

namespace VirtoCommerce.AzureBlobAssetsModule.Tests;

/// <summary>
/// A service principal connection string, and the urls a provider over it signs with a user delegation key.
/// Offline: the key request is the only call to the storage account and is substituted.
/// </summary>
public class AzureBlobServicePrincipalTests
{
    private const string ClientSecret = "not-a-real-secret";
    private const string ServicePrincipalConnectionString =
        "BlobEndpoint=https://myaccount.blob.core.windows.net;TenantId=00000000-0000-0000-0000-000000000001;ClientId=00000000-0000-0000-0000-000000000002;ClientSecret=" + ClientSecret;
    private const string SasConnectionString =
        "BlobEndpoint=https://myaccount.blob.core.windows.net;SharedAccessSignature=sv=2022-11-02&ss=b&srt=co&sp=rl&se=2099-01-01T00:00:00Z&sig=c2ln";
    private const string BlobUrl = "https://myaccount.blob.core.windows.net/mycontainer/folder/file.csv";
    private const string KeyObjectId = "00000000-0000-0000-0000-000000000003";

    private static readonly string _accountKeyConnectionString =
        $"DefaultEndpointsProtocol=https;AccountName=myaccount;AccountKey={Convert.ToBase64String(new byte[64])};EndpointSuffix=core.windows.net";

    [Fact]
    public void CreateServiceClient_ServicePrincipal_AddressesTheBlobEndpointWithoutAKey()
    {
        var client = AzureBlobConnectionString.CreateServiceClient(ServicePrincipalConnectionString);

        Assert.Equal(new Uri("https://myaccount.blob.core.windows.net"), client.Uri);
        Assert.Equal("myaccount", client.AccountName);
        Assert.False(client.CanGenerateAccountSasUri);
    }

    [Fact]
    public void IsServicePrincipal_EachConnectionForm_IsTrueForTheServicePrincipalOnly()
    {
        Assert.True(AzureBlobConnectionString.IsServicePrincipal(ServicePrincipalConnectionString));
        Assert.False(AzureBlobConnectionString.IsServicePrincipal(_accountKeyConnectionString));
        Assert.False(AzureBlobConnectionString.IsServicePrincipal(SasConnectionString));
    }

    [Theory]
    [InlineData("TenantId")]
    [InlineData("ClientId")]
    [InlineData("ClientSecret")]
    [InlineData("BlobEndpoint")]
    public void CreateServiceClient_ServicePrincipalKeyMissing_NamesTheKeyAndNeverTheSecret(string missingKey)
    {
        var connectionString = string.Join(';', Array.FindAll(
            ServicePrincipalConnectionString.Split(';'),
            x => !x.StartsWith(missingKey + "=", StringComparison.Ordinal)));

        var error = Assert.Throws<ArgumentException>(() => AzureBlobConnectionString.CreateServiceClient(connectionString));

        Assert.Contains($"{missingKey} is missing", error.Message);
        Assert.DoesNotContain(ClientSecret, error.Message);
    }

    [Fact]
    public void CreateServiceClient_ServicePrincipalEndpointNotAbsolute_Throws()
    {
        var connectionString = ServicePrincipalConnectionString.Replace("https://myaccount.blob.core.windows.net", "myaccount");

        var error = Assert.Throws<ArgumentException>(() => AzureBlobConnectionString.CreateServiceClient(connectionString));

        Assert.DoesNotContain(ClientSecret, error.Message);
    }

    [Fact]
    public void Constructor_SasConnection_LogsTheServiceUriWithoutTheToken()
    {
        // The SDK appends the token of a SAS connection string to the service client's Uri
        var logger = new CapturingLogger();

        _ = new AzureBlobProvider(CreateOptions(SasConnectionString), Mock.Of<IFileExtensionService>(), null, logger);

        var message = Assert.Single(logger.Messages);
        Assert.Contains("BlobServiceUri='https://myaccount.blob.core.windows.net/'", message);
        Assert.DoesNotContain("sig=", message);
    }

    [Fact]
    public async Task SearchAsync_SasConnection_LogsTheFolderUrlWithoutTheToken()
    {
        // With no public url, a listed folder url carries the token, and the Assets blade sends it back as the folder url
        using var storage = new StubBlobService(x => x.Contains("comp=list", StringComparison.Ordinal)
            ? new StubResponse(HttpStatusCode.OK, Body: "<EnumerationResults ServiceEndpoint=\"http://localhost/\" ContainerName=\"c\"><Blobs /><NextMarker /></EnumerationResults>")
            : new StubResponse(HttpStatusCode.OK));
        var logger = new CapturingLogger();
        var options = CreateOptions($"BlobEndpoint={storage.BlobEndpoint};SharedAccessSignature=sv=2022-11-02&ss=b&srt=co&sp=rl&se=2099-01-01T00:00:00Z&sig=c2ln");
        var provider = new AzureBlobProvider(options, Mock.Of<IFileExtensionService>(), null, logger);

        await provider.SearchAsync("https://myaccount.blob.core.windows.net/c/f/?sv=2022-11-02&sig=c2ln", keyword: null);

        Assert.Contains(logger.Messages, x => x.Contains("folderUrl='https://myaccount.blob.core.windows.net/c/f/'", StringComparison.Ordinal));
        Assert.DoesNotContain(logger.Messages, x => x.Contains("sig=", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SearchAsync_RelativeFolderUrlWithAToken_LogsItWithoutTheToken()
    {
        using var storage = new StubBlobService(x => x.Contains("comp=list", StringComparison.Ordinal)
            ? new StubResponse(HttpStatusCode.OK, Body: "<EnumerationResults ServiceEndpoint=\"http://localhost/\" ContainerName=\"c\"><Blobs /><NextMarker /></EnumerationResults>")
            : new StubResponse(HttpStatusCode.OK));
        var logger = new CapturingLogger();
        var provider = new AzureBlobProvider(CreateOptions(storage.ConnectionString), Mock.Of<IFileExtensionService>(), null, logger);

        await provider.SearchAsync("c/f/?sv=2022-11-02&sig=c2ln", keyword: null);

        Assert.Contains(logger.Messages, x => x.Contains("folderUrl='c/f/'", StringComparison.Ordinal));
        Assert.DoesNotContain(logger.Messages, x => x.Contains("sig=", StringComparison.Ordinal));
    }

    [Fact]
    public void Constructor_PublicUrlWithAToken_LogsItWithoutTheToken()
    {
        using var storage = new StubBlobService(HttpStatusCode.OK, errorCode: null);
        var logger = new CapturingLogger();
        var options = Options.Create(new AzureBlobOptions { ConnectionString = storage.ConnectionString, PublicUrl = "https://cdn.example.net/static?sv=2022-11-02&sig=c2ln" });

        _ = new AzureBlobProvider(options, Mock.Of<IFileExtensionService>(), null, logger);

        Assert.Contains(logger.Messages, x => x.Contains("https://cdn.example.net/static", StringComparison.Ordinal));
        Assert.DoesNotContain(logger.Messages, x => x.Contains("sig=", StringComparison.Ordinal));
    }

    // A url listed on a SAS connection with no public url carries the token, and an exception message may reach a log
    public static TheoryData<string> RefusedUrlsWithAToken()
    {
        return new TheoryData<string>("a container to move", "a parent url off the storage", "a dot segment");
    }

    private static Func<AzureBlobProvider, Task> RefusedOperation(string refused)
    {
        return refused switch
        {
            "a container to move" => x => x.MoveAsyncPublic("https://myaccount.blob.core.windows.net/c?sv=2022-11-02&sig=c2ln", "c/sub/"),
            "a parent url off the storage" => x => x.CreateFolderAsync(new BlobFolder { Name = "new", ParentUrl = "https://elsewhere.example.com/c/f/?sv=2022-11-02&sig=c2ln" }),
            "a dot segment" => x => x.GetBlobInfoAsync("c/f/../a.csv?sv=2022-11-02&sig=c2ln"),
            _ => throw new ArgumentOutOfRangeException(nameof(refused), refused, null),
        };
    }

    [Theory]
    [MemberData(nameof(RefusedUrlsWithAToken))]
    public async Task RefusedUrl_WithAToken_IsNamedWithoutTheToken(string refused)
    {
        var provider = CreateProvider(SasConnectionString);

        var exception = await Assert.ThrowsAsync<ArgumentException>(() => RefusedOperation(refused)(provider));

        Assert.False(exception.Message.Contains("sig=", StringComparison.Ordinal), refused);
    }

    // Given an absolute url on another host, such as a product image on a vendor's site, the url keeps its own query and
    // is not handed the token of the SAS connection or of the public url
    [Theory]
    [InlineData(null)]
    [InlineData("http://cdn.example.com/static?token=abc")]
    public void GetAbsoluteUrl_AbsoluteUrlOnAnotherHost_IsReturnedWithoutTheToken(string publicUrl)
    {
        using var storage = StubBlobService.Listing([]);
        var provider = storage.CreateProvider(publicUrl: publicUrl, connectionString: storage.HostStyleSasConnectionString);

        Assert.Equal("https://vendor.example.com/a.jpg?v=2", provider.GetAbsoluteUrl("https://vendor.example.com/a.jpg?v=2"));
    }

    [Fact]
    public void GetAbsoluteUrl_AbsoluteUrlOnTheSasConnection_GetsItsToken()
    {
        using var storage = StubBlobService.Listing([]);
        var provider = storage.CreateProvider(connectionString: storage.HostStyleSasConnectionString);

        var url = provider.GetAbsoluteUrl($"{storage.HostStyleBlobEndpoint}/c/a.jpg");

        Assert.StartsWith($"{storage.HostStyleBlobEndpoint}/c/a.jpg?", url, StringComparison.Ordinal);
        Assert.Contains("sig=c2ln", url, StringComparison.Ordinal);
    }

    // A relative url reads a "?" as part of the name, so a token a caller appended to it is in the name a message shows
    [Theory]
    [InlineData("a copy that fails")]
    [InlineData("an extension to move to")]
    [InlineData("an extension to write")]
    [InlineData("a destination in the source")]
    public async Task RefusedBlobNamedWithAToken_IsNamedWithoutTheToken(string refused)
    {
        const string token = "?sv=2022-11-02&sig=c2ln";
        using var storage = StubBlobService.Storing(["f/a.csv"], refused == "a copy that fails" ? "failed" : "success");
        var provider = storage.CreateProvider(hostStyle: true, isExtensionAllowed: _ => !refused.StartsWith("an extension", StringComparison.Ordinal));

        var exception = await Assert.ThrowsAsync<PlatformException>(() => refused switch
        {
            "an extension to write" => provider.OpenWriteAsync($"c/f/b.csv{token}"),
            "a destination in the source" => provider.MoveAsyncPublic("c/f/", $"c/f/x{token}/"),
            _ => provider.CopyAsync("c/f/a.csv", $"c/g/a.csv{token}"),
        });

        Assert.False(exception.Message.Contains("sig=", StringComparison.Ordinal), exception.Message);
    }

    [Fact]
    public async Task GetBlobInfoAsync_TaggedBlobWhoseTagsAreRefused_ReturnsTheBlob()
    {
        // A Reader or Contributor principal reads the blob and its tag count, and is refused the tags
        using var storage = new StubBlobService(x => x.Contains("comp=tags", StringComparison.Ordinal)
            ? new StubResponse(HttpStatusCode.Forbidden, "AuthorizationPermissionMismatch")
            : new StubResponse(HttpStatusCode.OK, Headers: new Dictionary<string, string> { ["x-ms-tag-count"] = "1" }));

        var blobInfo = await storage.CreateProvider().GetBlobInfoAsync("c/f/a.csv");

        Assert.Equal("a.csv", blobInfo?.Name);
        Assert.Contains(storage.RequestLines, x => x.Contains("comp=tags", StringComparison.Ordinal));
    }

    [Fact]
    public async Task GetBlobInfoAsync_UntaggedBlob_AsksForNoTags()
    {
        using var storage = new StubBlobService(_ => new StubResponse(HttpStatusCode.OK));

        await storage.CreateProvider().GetBlobInfoAsync("c/f/a.csv");

        Assert.StartsWith("HEAD ", Assert.Single(storage.RequestLines));
    }

    [Fact]
    public void CanGenerateSasUrl_EachConnectionForm_IsTrueForAnAccountKeyAndAServicePrincipal()
    {
        Assert.True(CreateProvider(_accountKeyConnectionString).CanGenerateSasUrl);
        Assert.True(CreateProvider(ServicePrincipalConnectionString).CanGenerateSasUrl);
        Assert.False(CreateProvider(SasConnectionString).CanGenerateSasUrl);
    }

    [Fact]
    public void GenerateSasUrl_HttpsEndpoint_SignsForHttpsOnly()
    {
        var accountKeyUrl = CreateProvider(_accountKeyConnectionString).GenerateSasUrl(BlobUrl, TimeSpan.FromDays(1));
        var servicePrincipalUrl = new FakeKeyProvider().GenerateSasUrl(BlobUrl, TimeSpan.FromDays(1));

        Assert.Equal(SasProtocol.Https, new BlobUriBuilder(new Uri(accountKeyUrl)).Sas.Protocol);
        Assert.Equal(SasProtocol.Https, new BlobUriBuilder(new Uri(servicePrincipalUrl)).Sas.Protocol);
    }

    // With no blob name, the signature would cover the container's resource name rather than a blob's. A folder without a
    // name ("mycontainer//") names no blob either.
    [Theory]
    [InlineData("mycontainer")]
    [InlineData("mycontainer/")]
    [InlineData("mycontainer//")]
    [InlineData("https://myaccount.blob.core.windows.net/mycontainer/")]
    public void GenerateSasUrl_UrlNamingNoBlob_Throws(string url)
    {
        Assert.Throws<ArgumentException>(() => CreateProvider(_accountKeyConnectionString).GenerateSasUrl(url, TimeSpan.FromDays(1)));
    }

    [Fact]
    public void GenerateSasUrl_HttpEndpoint_SignsForHttpAsWell()
    {
        // The local emulator listens on plain http
        var provider = CreateProvider("UseDevelopmentStorage=true");

        var signedUrl = new BlobUriBuilder(new Uri(provider.GenerateSasUrl("mycontainer/folder/file.csv", TimeSpan.FromDays(1))));

        Assert.Equal("http", signedUrl.Scheme);
        Assert.Equal("mycontainer", signedUrl.BlobContainerName);
        Assert.Equal("folder/file.csv", signedUrl.BlobName);
        Assert.Equal(SasProtocol.HttpsAndHttp, signedUrl.Sas.Protocol);
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipal_SignsTheBlobReadOnlyWithAUserDelegationKey()
    {
        var provider = new FakeKeyProvider();

        var signedUrl = provider.GenerateSasUrl(BlobUrl, TimeSpan.FromDays(1));

        var builder = new BlobUriBuilder(new Uri(signedUrl));
        Assert.Equal("mycontainer", builder.BlobContainerName);
        Assert.Equal("folder/file.csv", builder.BlobName);
        Assert.Equal("r", builder.Sas.Permissions);
        Assert.Equal("b", builder.Sas.Resource);
        Assert.Equal(KeyObjectId, builder.Sas.KeyObjectId);
        Assert.False(string.IsNullOrEmpty(builder.Sas.Signature));
        Assert.InRange(builder.Sas.ExpiresOn, DateTimeOffset.UtcNow.AddDays(1).AddMinutes(-1), DateTimeOffset.UtcNow.AddDays(1).AddMinutes(1));
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipalSeveralUrls_RequestsOneKey()
    {
        var provider = new FakeKeyProvider();

        //The key is requested for six days, so it covers any url that expires within them
        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromDays(1));
        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromDays(2));

        Assert.Equal(1, provider.KeyRequests);
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipalKeyExpiresBeforeTheUrl_RequestsANewKey()
    {
        var provider = new FakeKeyProvider { KeyLifetime = TimeSpan.FromHours(1) };

        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromMinutes(30));
        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromDays(1));

        Assert.Equal(2, provider.KeyRequests);
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipal_RequestsTheKeyForSixDays()
    {
        var provider = new FakeKeyProvider();

        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromHours(1));

        //A day short of the seven-day limit, so a clock running ahead of the storage account's is not refused
        Assert.InRange(provider.LastRequestedExpiry, DateTimeOffset.UtcNow.AddDays(6).AddMinutes(-1), DateTimeOffset.UtcNow.AddDays(6).AddMinutes(1));
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipalLongerThanTheKey_ExpiresWithTheKey()
    {
        //The storage account may hand out a key shorter than requested; the url does not outlive it
        var provider = new FakeKeyProvider { KeyLifetime = TimeSpan.FromDays(3) };

        var signedUrl = provider.GenerateSasUrl(BlobUrl, TimeSpan.FromDays(6));

        Assert.Equal(1, provider.KeyRequests);
        Assert.InRange(new BlobUriBuilder(new Uri(signedUrl)).Sas.ExpiresOn, DateTimeOffset.UtcNow.AddDays(3).AddMinutes(-1), DateTimeOffset.UtcNow.AddDays(3).AddMinutes(1));
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipalLongUrlsAndAKeyUnderADayOld_RequestOneKey()
    {
        var provider = new FakeKeyProvider { KeyLifetime = TimeSpan.FromDays(5.5) };

        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromHours(1));
        var signedUrl = provider.GenerateSasUrl(BlobUrl, TimeSpan.FromDays(6));

        Assert.Equal(1, provider.KeyRequests);
        Assert.InRange(new BlobUriBuilder(new Uri(signedUrl)).Sas.ExpiresOn, DateTimeOffset.UtcNow.AddDays(5.5).AddMinutes(-1), DateTimeOffset.UtcNow.AddDays(5.5).AddMinutes(1));
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipalLongUrlAndAKeyOverADayOld_RequestsANewKey()
    {
        var provider = new FakeKeyProvider { KeyLifetime = TimeSpan.FromDays(4) };

        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromHours(1));
        provider.KeyLifetime = null;
        var signedUrl = provider.GenerateSasUrl(BlobUrl, TimeSpan.FromDays(6));

        Assert.Equal(2, provider.KeyRequests);
        Assert.Equal(provider.LastRequestedExpiry, new BlobUriBuilder(new Uri(signedUrl)).Sas.ExpiresOn, TimeSpan.FromSeconds(1));
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipalUrlsSignedAtOnceOnAColdProvider_RequestOneKey()
    {
        var provider = new FakeKeyProvider { RequestDuration = TimeSpan.FromMilliseconds(200) };

        var signedUrls = SignAtOnce(provider, 8, TimeSpan.FromDays(1));

        Assert.All(signedUrls, Assert.NotNull);
        Assert.Equal(1, provider.KeyRequests);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void GenerateSasUrl_ServicePrincipalRenewalFailsWhileTheKeyIsValid_SignsWithTheCachedKey(bool authenticationFails)
    {
        var provider = new FakeKeyProvider { KeyLifetime = TimeSpan.FromDays(4) };
        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromHours(1));
        provider.Failure = authenticationFails
            ? new AuthenticationFailedException("Entra ID is unavailable")
            : new RequestFailedException(503, "Server busy", "ServerBusy", null);

        //Six days need a key over a day younger, so the four-day one is renewed, and the renewal fails
        var signedUrl = provider.GenerateSasUrl(BlobUrl, TimeSpan.FromDays(6));

        Assert.Equal(2, provider.KeyRequests);
        Assert.InRange(new BlobUriBuilder(new Uri(signedUrl)).Sas.ExpiresOn, DateTimeOffset.UtcNow.AddDays(4).AddMinutes(-1), DateTimeOffset.UtcNow.AddDays(4).AddMinutes(1));
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipalUrlsSignedAtOnceWhileRenewalFails_AllSignWithTheCachedKey()
    {
        var provider = new FakeKeyProvider { KeyLifetime = TimeSpan.FromDays(4) };
        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromHours(1));
        provider.Failure = new RequestFailedException(503, "Server busy", "ServerBusy", null);
        provider.RequestDuration = TimeSpan.FromMilliseconds(50);

        var signedUrls = SignAtOnce(provider, 8, TimeSpan.FromDays(6));

        Assert.All(signedUrls, x => Assert.InRange(new BlobUriBuilder(new Uri(x)).Sas.ExpiresOn, DateTimeOffset.UtcNow.AddDays(4).AddMinutes(-1), DateTimeOffset.UtcNow.AddDays(4).AddMinutes(1)));
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipalFirstKeyRequestFails_Throws()
    {
        var provider = new FakeKeyProvider { Failure = new RequestFailedException(403, "Not authorized", "AuthorizationPermissionMismatch", null) };

        Assert.Throws<RequestFailedException>(() => provider.GenerateSasUrl(BlobUrl, TimeSpan.FromDays(1)));
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipalRenewalFailsAfterTheKeyExpired_Throws()
    {
        //A key that has already expired stands for one cached before the outage outlasted it
        var provider = new FakeKeyProvider { KeyLifetime = TimeSpan.FromMinutes(-1) };
        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromHours(1));
        provider.Failure = new RequestFailedException(503, "Server busy", "ServerBusy", null);

        Assert.Throws<RequestFailedException>(() => provider.GenerateSasUrl(BlobUrl, TimeSpan.FromHours(1)));
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipalRenewalFailsWithAKeyMinutesFromExpiry_Throws()
    {
        var provider = new FakeKeyProvider { KeyLifetime = TimeSpan.FromMinutes(1) };
        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromSeconds(30));
        provider.Failure = new RequestFailedException(503, "Server busy", "ServerBusy", null);

        Assert.Throws<RequestFailedException>(() => provider.GenerateSasUrl(BlobUrl, TimeSpan.FromHours(1)));
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipalKeyRunsShortDuringAFailingRenewal_Throws()
    {
        //Enough left when the renewal starts, short of five minutes once the failing request returns
        var provider = new FakeKeyProvider { KeyLifetime = TimeSpan.FromMinutes(5).Add(TimeSpan.FromMilliseconds(500)) };
        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromMinutes(1));
        provider.Failure = new RequestFailedException(503, "Server busy", "ServerBusy", null);
        provider.RequestDuration = TimeSpan.FromSeconds(1);

        Assert.Throws<RequestFailedException>(() => provider.GenerateSasUrl(BlobUrl, TimeSpan.FromHours(1)));
    }

    [Theory]
    [InlineData("unreachable")]
    [InlineData("timeout")]
    [InlineData("timeout and unreachable")]
    [InlineData("connection dropped")]
    [InlineData("timeout once")]
    [InlineData("connection dropped once")]
    [InlineData("Entra ID timeout")]
    public void GenerateSasUrl_ServicePrincipalRenewalUnreachable_SignsWithTheCachedKey(string transportFailure)
    {
        var provider = new FakeKeyProvider { KeyLifetime = TimeSpan.FromDays(4) };
        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromHours(1));
        provider.Failure = CreateTransportFailure(transportFailure);

        var signedUrl = provider.GenerateSasUrl(BlobUrl, TimeSpan.FromDays(6));

        //The renewal was attempted, and the url expires with the cached key
        Assert.Equal(2, provider.KeyRequests);
        Assert.InRange(new BlobUriBuilder(new Uri(signedUrl)).Sas.ExpiresOn, DateTimeOffset.UtcNow.AddDays(4).AddMinutes(-1), DateTimeOffset.UtcNow.AddDays(4).AddMinutes(1));
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipalRenewalFailsWithAnotherError_Throws()
    {
        var provider = new FakeKeyProvider { KeyLifetime = TimeSpan.FromDays(4) };
        provider.GenerateSasUrl(BlobUrl, TimeSpan.FromHours(1));
        provider.Failure = new AggregateException(new RequestFailedException("No such host is known."), new InvalidOperationException("A bug"));

        Assert.Throws<AggregateException>(() => provider.GenerateSasUrl(BlobUrl, TimeSpan.FromDays(6)));
    }

    [Fact]
    public async Task GetTagsAsync_BlobWithoutTags_IsEmptyWithoutAskingForThem()
    {
        var blob = new Mock<BlobBaseClient>();

        var tags = await AzureBlobProvider.GetTagsAsync(blob.Object, BlobsModelFactory.BlobProperties(tagCount: 0));

        Assert.NotNull(tags);
        Assert.Empty(tags);
        blob.Verify(x => x.GetTagsAsync(It.IsAny<BlobRequestConditions>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task GetTagsAsync_RoleWithoutTagsRead_ReturnsNoTagsInsteadOfFailing()
    {
        //Storage Blob Data Reader and Contributor read a blob, but Get Blob Tags answers them 403
        var blob = new Mock<BlobBaseClient>();
        blob.Setup(x => x.GetTagsAsync(It.IsAny<BlobRequestConditions>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new RequestFailedException(403, "This request is not authorized to perform this operation using this permission.", "AuthorizationPermissionMismatch", null));

        var tags = await AzureBlobProvider.GetTagsAsync(blob.Object, BlobsModelFactory.BlobProperties(tagCount: 2));

        Assert.Null(tags);
    }

    [Fact]
    public async Task GetTagsAsync_OtherFailure_IsNotSwallowed()
    {
        var blob = new Mock<BlobBaseClient>();
        blob.Setup(x => x.GetTagsAsync(It.IsAny<BlobRequestConditions>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new RequestFailedException(503, "Server busy", "ServerBusy", null));

        await Assert.ThrowsAsync<RequestFailedException>(() => AzureBlobProvider.GetTagsAsync(blob.Object, BlobsModelFactory.BlobProperties(tagCount: 2)));
    }

    [Fact]
    public void GenerateSasUrl_ServicePrincipalLongerThanSixDays_Throws()
    {
        var provider = new FakeKeyProvider();

        Assert.Throws<ArgumentOutOfRangeException>(() => provider.GenerateSasUrl(BlobUrl, TimeSpan.FromDays(6).Add(TimeSpan.FromSeconds(1))));
        Assert.Equal(0, provider.KeyRequests);
    }

    [Fact]
    public void GenerateSasUrl_AccountKeyLongerThanSixDays_SignsForTheWholeTimeWithTheAccountKey()
    {
        var provider = CreateProvider(_accountKeyConnectionString);

        var signedUrl = provider.GenerateSasUrl(BlobUrl, TimeSpan.FromDays(30));

        var sas = new BlobUriBuilder(new Uri(signedUrl)).Sas;
        Assert.Null(sas.KeyObjectId);
        Assert.InRange(sas.ExpiresOn, DateTimeOffset.UtcNow.AddDays(30).AddMinutes(-1), DateTimeOffset.UtcNow.AddDays(30).AddMinutes(1));
    }

    [Theory]
    [InlineData("https://myaccount.blob.core.windows.net/mycontainer/folder/a%2520b.csv", "folder/a%20b.csv")]
    [InlineData("https://myaccount.blob.core.windows.net/mycontainer/folder/a+b.csv", "folder/a+b.csv")]
    [InlineData("https://myaccount.blob.core.windows.net/mycontainer/folder/a%2Bb.csv", "folder/a+b.csv")]
    [InlineData("https://myaccount.blob.core.windows.net/mycontainer/folder/a%20b.csv", "folder/a b.csv")]
    // An absolute url with a space written out is absolute too, and its path is decoded once as well
    [InlineData("https://myaccount.blob.core.windows.net/mycontainer/folder/a b%2520c.csv", "folder/a b%20c.csv")]
    [InlineData("/mycontainer/folder/a%20b.csv", "folder/a b.csv")]
    [InlineData("mycontainer/folder/a+b.csv", "folder/a+b.csv")]
    public void GenerateSasUrl_EscapedBlobName_SignsTheSameBlob(string blobUrl, string blobName)
    {
        var accountKeyUrl = new BlobUriBuilder(new Uri(CreateProvider(_accountKeyConnectionString).GenerateSasUrl(blobUrl, TimeSpan.FromDays(1))));
        var servicePrincipalUrl = new BlobUriBuilder(new Uri(new FakeKeyProvider().GenerateSasUrl(blobUrl, TimeSpan.FromDays(1))));

        Assert.Equal(("mycontainer", blobName), (accountKeyUrl.BlobContainerName, accountKeyUrl.BlobName));
        Assert.Equal(("mycontainer", blobName), (servicePrincipalUrl.BlobContainerName, servicePrincipalUrl.BlobName));
    }

    //What Azure.Core 1.53 throws when the request does not get an answer: the retry policy aggregates the attempts
    //that threw, or rethrows the only one. A timeout is a TaskCanceledException, from the storage pipeline and from
    //Azure.Identity alike, and a connection dropped while the response is read an IOException.
    private static Exception CreateTransportFailure(string transportFailure)
    {
        return transportFailure switch
        {
            "unreachable" => new AggregateException("Retry failed after 2 tries.",
                new RequestFailedException("No such host is known."), new RequestFailedException("No such host is known.")),
            "timeout" => new AggregateException("Retry failed after 2 tries.",
                new TaskCanceledException("The operation was cancelled because it exceeded the configured timeout of 0:01:40."),
                new TaskCanceledException("The operation was cancelled because it exceeded the configured timeout of 0:01:40.")),
            "timeout and unreachable" => new AggregateException("Retry failed after 2 tries.",
                new TaskCanceledException("The operation was cancelled because it exceeded the configured timeout of 0:01:40."),
                new RequestFailedException("No connection could be made because the target machine actively refused it.")),
            "connection dropped" => new AggregateException("Retry failed after 2 tries.",
                new IOException("Unable to read data from the transport connection."), new IOException("Unable to read data from the transport connection.")),
            "timeout once" => new TaskCanceledException("The operation was cancelled because it exceeded the configured timeout of 0:01:40."),
            "connection dropped once" => new IOException("Unable to read data from the transport connection."),
            "Entra ID timeout" => new AggregateException("Retry failed after 2 tries.",
                new AggregateException(new OperationCanceledException()), new OperationCanceledException()),
            _ => throw new ArgumentOutOfRangeException(nameof(transportFailure)),
        };
    }

    /// <summary>
    /// Signs from several threads released together, so each reaches the key cache while the others do. A thread
    /// of its own per caller, as a pool may not start them all before the barrier needs them.
    /// </summary>
    private static string[] SignAtOnce(AzureBlobProvider provider, int callers, TimeSpan expiresIn)
    {
        using var barrier = new Barrier(callers);
        var signing = Enumerable.Range(0, callers)
            .Select(_ => Task.Factory.StartNew(() =>
            {
                barrier.SignalAndWait();

                return provider.GenerateSasUrl(BlobUrl, expiresIn);
            }, TaskCreationOptions.LongRunning))
            .ToArray();

        return Task.WhenAll(signing).GetAwaiter().GetResult();
    }

    // vc-module-content creates a provider per operation. Over one client, the providers share its credential and the
    // token it got: a client created with each provider requested a new token from Microsoft Entra ID on its first call.
    [Fact]
    public async Task ProvidersOverOneClient_RequestTheTokenOnce()
    {
        var credential = new CountingCredential();
        var storage = new BlobNotFoundHandler();
        var client = new BlobServiceClient(new Uri("https://myaccount.blob.core.windows.net"), credential, new BlobClientOptions
        {
            Transport = new HttpClientTransport(new HttpClient(storage)),
            Retry = { MaxRetries = 0 },
        });

        for (var i = 0; i < 3; i++)
        {
            Assert.Null(await new SharedClientProvider(client, ServicePrincipalConnectionString).GetBlobInfoAsync("c/f/a.csv"));
        }

        Assert.Equal(3, storage.Requests);
        Assert.Equal(1, credential.Requests);
    }

    [Theory]
    [InlineData(ServicePrincipalConnectionString, true)]
    [InlineData(SasConnectionString, false)]
    public void ProviderOverAClient_SignsWithAUserDelegationKeyWhenTheConnectionStringNamesAServicePrincipal(string connectionString, bool canSign)
    {
        var client = new BlobServiceClient(new Uri("https://myaccount.blob.core.windows.net"), new CountingCredential());

        Assert.Equal(canSign, new SharedClientProvider(client, connectionString).CanGenerateSasUrl);
    }

    [Fact]
    public void ProviderOverNoClient_Throws()
    {
        Assert.Throws<ArgumentNullException>(() => new SharedClientProvider(null, ServicePrincipalConnectionString));
    }

    private static AzureBlobProvider CreateProvider(string connectionString)
    {
        return new AzureBlobProvider(CreateOptions(connectionString), Mock.Of<IFileExtensionService>(), null);
    }

    private static IOptions<AzureBlobOptions> CreateOptions(string connectionString)
    {
        return Options.Create(new AzureBlobOptions { ConnectionString = connectionString });
    }

    private sealed class CapturingLogger : ILogger<AzureBlobProvider>
    {
        public List<string> Messages { get; } = [];

        public IDisposable BeginScope<TState>(TState state)
            where TState : notnull
        {
            return null;
        }

        public bool IsEnabled(LogLevel logLevel)
        {
            return true;
        }

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception exception, Func<TState, Exception, string> formatter)
        {
            Messages.Add(formatter(state, exception));
        }
    }

    private sealed class SharedClientProvider(BlobServiceClient client, string connectionString)
        : AzureBlobProvider(client, CreateOptions(connectionString), Mock.Of<IFileExtensionService>(), null, null);

    private sealed class CountingCredential : TokenCredential
    {
        private int _requests;

        public int Requests => _requests;

        public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _requests);

            return new AccessToken("token", DateTimeOffset.UtcNow.AddHours(1));
        }

        public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken)
        {
            return ValueTask.FromResult(GetToken(requestContext, cancellationToken));
        }
    }

    // Over https, as a bearer token is sent on https only
    private sealed class BlobNotFoundHandler : HttpMessageHandler
    {
        private int _requests;

        public int Requests => _requests;

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _requests);

            var response = new HttpResponseMessage(HttpStatusCode.NotFound) { RequestMessage = request };
            response.Headers.Add("x-ms-error-code", "BlobNotFound");

            return Task.FromResult(response);
        }
    }

    private sealed class FakeKeyProvider() : AzureBlobProvider(CreateOptions(ServicePrincipalConnectionString), Mock.Of<IFileExtensionService>(), null)
    {
        private int _keyRequests;

        public int KeyRequests => _keyRequests;

        public DateTimeOffset LastRequestedExpiry { get; private set; }

        // Null: the key lasts as long as requested. A shorter one stands for a key requested days ago
        public TimeSpan? KeyLifetime { get; set; }

        // How long a key request takes, so callers arriving together overlap it
        public TimeSpan RequestDuration { get; set; }

        // Thrown by every key request while set
        public Exception Failure { get; set; }

        protected override UserDelegationKey RequestUserDelegationKey(DateTimeOffset expiresOn)
        {
            Interlocked.Increment(ref _keyRequests);
            Thread.Sleep(RequestDuration);

            if (Failure is not null)
            {
                throw Failure;
            }

            LastRequestedExpiry = expiresOn;

            //Positional: the factory has two overloads with the same parameter names in a different order
            return BlobsModelFactory.UserDelegationKey(
                KeyObjectId,
                "00000000-0000-0000-0000-000000000001",
                DateTimeOffset.UtcNow,
                KeyLifetime is null ? expiresOn : DateTimeOffset.UtcNow.Add(KeyLifetime.Value),
                "b",
                "2025-01-05",
                Convert.ToBase64String(new byte[32]));
        }
    }
}
