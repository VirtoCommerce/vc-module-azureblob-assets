using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Azure;
using Azure.Identity;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;
using Azure.Storage.Sas;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VirtoCommerce.Assets.Abstractions;
using VirtoCommerce.AssetsModule.Core.Assets;
using VirtoCommerce.AssetsModule.Core.Events;
using VirtoCommerce.AssetsModule.Core.Model;
using VirtoCommerce.AssetsModule.Core.Services;
using VirtoCommerce.Platform.Core.Common;
using VirtoCommerce.Platform.Core.Events;
using VirtoCommerce.Platform.Core.Exceptions;
using VirtoCommerce.Platform.Core.Extensions;
using BlobInfo = VirtoCommerce.AssetsModule.Core.Assets.BlobInfo;

[assembly: InternalsVisibleTo("VirtoCommerce.AzureBlobAssetsModule.Tests")]

namespace VirtoCommerce.AzureBlobAssetsModule.Core
{
    public class AzureBlobProvider : IBlobStorageProvider, IBlobUrlResolver, ICommonBlobProvider, IAzureBlobUrlResolver
    {
        public const string ProviderName = "AzureBlobStorage";
        public const string BlobCacheControlPropertyValue = "public, max-age=604800";
        private const string Delimiter = "/";
        // The empty blob CreateFolderAsync writes, since a folder exists only while a blob is in it
        private const string FolderMarkerName = ".keep";
        private static readonly char[] _relativeUrlSeparators = [Delimiter[0], '\\'];
        private static readonly char[] _absoluteUrlSeparators = [Delimiter[0]];
        private static readonly char[] _queryOrFragmentStarts = ['#', '?'];
        // What Uri trims from the end of a url before it reads it
        private static readonly char[] _whitespaceTrimmedFromAUrl = [' ', '\t', '\r', '\n'];

        /// <summary>
        /// The longest a url signed by a service principal can be asked for, and how long a requested user delegation
        /// key lasts. A day short of the seven-day limit: the storage account refuses a key that ends past seven days
        /// by its own clock, and the server's clock may run ahead of it. A url still expires with the key that signs
        /// it, so a six-day url signed with a key some hours old lasts that much less.
        /// </summary>
        public static readonly TimeSpan MaxUserDelegationSasLifetime = TimeSpan.FromDays(6);

        /// <summary>
        /// How old a key may grow before a url asking to outlive it gets a new one. So a long url requests a key at
        /// most once a day, not once per url.
        /// </summary>
        private static readonly TimeSpan _userDelegationKeyRenewal = TimeSpan.FromDays(1);

        // A failed renewal falls back to the cached key only while a url it signs still lasts this long
        private static readonly TimeSpan _minimumFallbackKeyLifetime = TimeSpan.FromMinutes(5);

        private readonly BlobServiceClient _blobServiceClient;
        private readonly bool _signsWithUserDelegationKey;
        private UserDelegationKey _userDelegationKey;
        private readonly object _userDelegationKeyLock = new();
        private readonly Uri _publicBaseUri;
        // _publicBaseUri as a base to make urls relative to: path only, ending with a delimiter
        private readonly Uri _publicRelativeBaseUri;
        private readonly bool _allowBlobPublicAccess;
        private readonly IFileExtensionService _fileExtensionService;
        private readonly IEventPublisher _eventPublisher;
        private readonly ILogger<AzureBlobProvider> _logger;

        public AzureBlobProvider(
            IOptions<AzureBlobOptions> options,
            IFileExtensionService fileExtensionService,
            IEventPublisher eventPublisher)
            : this(options, fileExtensionService, eventPublisher, NullLogger<AzureBlobProvider>.Instance)
        {
        }

        public AzureBlobProvider(
            IOptions<AzureBlobOptions> options,
            IFileExtensionService fileExtensionService,
            IEventPublisher eventPublisher,
            ILogger<AzureBlobProvider> logger)
            : this(AzureBlobConnectionString.CreateServiceClient(options.Value.ConnectionString), options, fileExtensionService, eventPublisher, logger)
        {
        }

        /// <summary>
        /// A provider over a client that the caller keeps, such as one <see cref="AzureBlobConnectionString.CreateServiceClient(string)"/>
        /// created for the connection string of <paramref name="options"/>. Providers created per operation then share
        /// the client's credential and its access token: with a service principal, a client created with each provider
        /// requests a new token from Microsoft Entra ID on its first call. The client must be the one that connection
        /// string describes, since a url is signed with a user delegation key when it names a service principal.
        /// </summary>
        protected AzureBlobProvider(
            BlobServiceClient blobServiceClient,
            IOptions<AzureBlobOptions> options,
            IFileExtensionService fileExtensionService,
            IEventPublisher eventPublisher,
            ILogger<AzureBlobProvider> logger)
        {
            ArgumentNullException.ThrowIfNull(blobServiceClient);

            _blobServiceClient = blobServiceClient;
            _signsWithUserDelegationKey = AzureBlobConnectionString.IsServicePrincipal(options.Value.ConnectionString);
            _logger = logger ?? NullLogger<AzureBlobProvider>.Instance;
            _publicBaseUri = NormalizePublicUrl(options.Value.PublicUrl, _blobServiceClient.Uri.Scheme);
            _publicRelativeBaseUri = _publicBaseUri is null
                ? null
                : new Uri(_publicBaseUri.GetLeftPart(UriPartial.Path).TrimEnd(Delimiter[0]) + Delimiter);
            _allowBlobPublicAccess = options.Value.AllowBlobPublicAccess;
            _fileExtensionService = fileExtensionService;
            _eventPublisher = eventPublisher;

            // Without the query: the SDK appends the token of a SAS connection string to the service client's Uri, and
            // to every container and blob client's Uri built from it. A public url may carry a token of its own.
            _logger.LogInformation(
                "AzureBlobProvider initialized. BlobServiceUri='{BlobServiceUri}', PublicUrlConfigured='{PublicUrlValue}', PublicBaseUri='{PublicBaseUri}', AllowBlobPublicAccess={AllowBlobPublicAccess}",
                _blobServiceClient.Uri.GetLeftPart(UriPartial.Path),
                string.IsNullOrWhiteSpace(options.Value.PublicUrl) ? "(empty)" : WithoutQuery(options.Value.PublicUrl),
                _publicBaseUri?.GetLeftPart(UriPartial.Path) ?? "(null - falls back to blob service Uri)",
                _allowBlobPublicAccess);
        }

        private static Uri NormalizePublicUrl(string publicUrl, string defaultScheme)
        {
            if (string.IsNullOrWhiteSpace(publicUrl))
            {
                return null;
            }

            if (publicUrl.Contains("://", StringComparison.Ordinal)
                && Uri.TryCreate(publicUrl, UriKind.Absolute, out var absolute))
            {
                return absolute;
            }

            return new UriBuilder(defaultScheme, publicUrl).Uri;
        }

        private Uri GetPublicBaseUri() => _publicBaseUri ?? _blobServiceClient.Uri;

        #region ICommonBlobProvider members

        public bool Exists(string blobUrl)
        {
            return ExistsAsync(blobUrl).GetAwaiter().GetResult();
        }

        public async Task<bool> ExistsAsync(string blobUrl)
        {
            var blobInfo = await GetBlobInfoAsync(blobUrl);
            return blobInfo != null;
        }

        #endregion ICommonBlobProvider members

        #region IBlobStorageProvider Members

        /// <summary>
        /// Get blob info by URL
        /// </summary>
        /// <param name="blobUrl">Absolute or relative URL to get blob</param>
        public virtual async Task<BlobInfo> GetBlobInfoAsync(string blobUrl)
        {
            if (string.IsNullOrEmpty(blobUrl))
            {
                throw new ArgumentNullException(nameof(blobUrl));
            }

            BlobInfo result = null;
            try
            {
                var blob = GetBlockBlobClient(blobUrl);
                var props = await blob.GetPropertiesAsync();
                var tags = await GetTagsAsync(blob, props.Value);
                result = ConvertToBlobInfo(blob, props.Value, tags);
            }
            catch (RequestFailedException ex) when (ex.ErrorCode == BlobErrorCode.BlobNotFound || ex.ErrorCode == BlobErrorCode.ContainerNotFound)
            {
                // Since the storage account is based on transaction volume, it is better to handle the 404 (BlobNotFound) exception because that is just one api call, as opposed to checking the BlobClient.ExistsAsync() first and then making the BlobClient.DownloadAsync() call (2 api transactions).
                //https://elcamino.cloud/articles/2020-03-30-azure-storage-blobs-net-sdk-v12-upgrade-guide-and-tips.html
                // Only a missing blob or container means "not there", the same codes BlobBaseClient.ExistsAsync treats as false.
                // Any other failure (a refused credential, throttling, an unreachable account) reaches the caller.
            }

            return result;
        }

        /// <summary>
        /// The blob's tags: empty when it has none, null when the credential may not read them.
        /// </summary>
        /// <remarks>
        /// Reading tags takes <c>blobs/tags/read</c>, which only Storage Blob Data Owner has among the built-in roles; a
        /// service principal with Storage Blob Data Reader or Contributor reads the blob but is refused its tags. That
        /// refusal must not make a readable blob look missing. Asked only when the properties count a tag, which also
        /// saves a billed request for every untagged blob.
        /// </remarks>
        internal static async Task<IDictionary<string, string>> GetTagsAsync(BlobBaseClient blob, BlobProperties properties)
        {
            if (properties.TagCount <= 0)
            {
                return new Dictionary<string, string>();
            }

            try
            {
                return (await blob.GetTagsAsync()).Value?.Tags;
            }
            catch (RequestFailedException ex) when (ex.Status == (int)HttpStatusCode.Forbidden)
            {
                return null;
            }
        }

        /// <summary>
        /// Open stream for read blob by relative or absolute url
        /// </summary>
        /// <param name="blobUrl"></param>
        /// <returns>blob stream</returns>
        public virtual Stream OpenRead(string blobUrl)
        {
            return OpenReadAsync(blobUrl).GetAwaiter().GetResult();
        }

        public virtual Task<Stream> OpenReadAsync(string blobUrl)
        {
            if (string.IsNullOrEmpty(blobUrl))
            {
                throw new ArgumentNullException(nameof(blobUrl));
            }

            var blob = GetBlockBlobClient(blobUrl);

            return blob.OpenReadAsync();
        }

        /// <summary>
        /// Open blob for write by relative or absolute url
        /// </summary>
        /// <param name="blobUrl"></param>
        /// <returns>blob stream</returns>
        public virtual Stream OpenWrite(string blobUrl)
        {
            return OpenWriteAsync(blobUrl).GetAwaiter().GetResult();
        }

        public virtual async Task<Stream> OpenWriteAsync(string blobUrl)
        {
            var filePath = GetFilePathFromUrl(blobUrl);

            if (filePath == null)
            {
                throw new ArgumentException("Cannot get file path from URL", nameof(blobUrl));
            }

            if (!await _fileExtensionService.IsExtensionAllowedAsync(filePath))
            {
                throw new PlatformException($"File extension {Path.GetExtension(WithoutQuery(filePath))} is not allowed. Please contact administrator.");
            }

            var container = await CreateContainerIfNotExists(blobUrl);
            var blob = container.GetBlockBlobClient(filePath);

            var options = new BlockBlobOpenWriteOptions
            {
                HttpHeaders = new BlobHttpHeaders
                {
                    // Use HTTP response headers to instruct the browser regarding the safe use of uploaded files, when downloaded from the system
                    ContentType = MimeTypeResolver.ResolveContentType(filePath),
                    // Leverage Browser Caching - 7days
                    // Setting Cache-Control on Azure Blobs can help reduce bandwidth and improve the performance by preventing consumers from having to continuously download resources.
                    // More Info https://developers.google.com/speed/docs/insights/LeverageBrowserCaching
                    CacheControl = BlobCacheControlPropertyValue
                }
            };

            // FlushLessStream wraps BlockBlobWriteStream to not use Flush multiple times.
            // !!! Call Flush several times on a plain BlockBlobWriteStream causes stream hangs/errors.
            // https://github.com/Azure/azure-sdk-for-net/issues/20652
            return new BlobUploadStream(new FlushLessStream(await blob.OpenWriteAsync(true, options)), blobUrl, ProviderName, _eventPublisher);
        }

        public virtual async Task RemoveAsync(string[] urls)
        {
            ArgumentNullException.ThrowIfNull(urls);

            var urlsToDelete = urls.Where(x => !string.IsNullOrWhiteSpace(x)).ToArray();

            if (urlsToDelete.Length == 0)
            {
                return;
            }

            // Every url is resolved, and every folder listed, before the first delete, so a url or a listed name refused
            // on the way does not leave the removal half done
            var targets = urlsToDelete.Select(GetRemoveTarget).ToArray();

            var blobsToDelete = new List<BlobClient>();
            var containersToDelete = new List<BlobContainerClient>();

            foreach (var (container, path, isFolder) in targets)
            {
                if (path is null)
                {
                    containersToDelete.Add(container);
                }
                else if (isFolder)
                {
                    var names = container.GetBlobsAsync(BlobTraits.None, BlobStates.None, path, CancellationToken.None).Select(x => x.Name);
                    await foreach (var name in names)
                    {
                        // A request uri is normalized: a listed "f/../../other/x" would be deleted as "/other/x"
                        ThrowIfDotSegment(name);

                        if (IsFolderMarkerAddressedAsAnotherBlob(name))
                        {
                            continue;
                        }

                        blobsToDelete.Add(container.GetBlobClient(name));
                    }
                }
                else
                {
                    blobsToDelete.Add(container.GetBlobClient(path));
                }
            }

            // The blobs first: a blob in a container that is being deleted is refused with 409 ContainerBeingDeleted
            foreach (var blob in blobsToDelete)
            {
                await blob.DeleteIfExistsAsync();
            }

            foreach (var container in containersToDelete)
            {
                await container.DeleteIfExistsAsync();
            }

            await RaiseBlobDeletedEvent(urlsToDelete);
        }

        /// <summary>
        /// The container a url to remove is in, and the blob or folder it names in it, or a null path for the container
        /// itself. Read as every other operation reads it, so a "#" or "?" in a relative url is part of the blob name:
        /// <c>c/f/a#b.csv</c> removes <c>f/a#b.csv</c>.
        /// </summary>
        private (BlobContainerClient Container, string Path, bool IsFolder) GetRemoveTarget(string url)
        {
            var isFolder = IsFolderUrl(url);

            return (GetBlobContainerClient(url), GetBlobPathFromUrl(url, isFolder), isFolder);
        }

        /// <summary>
        /// The prefix of the folder a folder url names, the name of the blob any other url names, or null when the url
        /// names a container. A url naming the folder without a name, or a folder in it, is refused: <c>c//</c> is the
        /// folder a blob named <c>/a.csv</c> is listed in. Read as container <c>c</c>, it would remove, move or copy the
        /// whole container; and every name listed in it starts with a "/", which the SDK drops, so <c>c//x/</c> would
        /// remove or move <c>x/a.csv</c> for the listed <c>/x/a.csv</c>.
        /// </summary>
        private string GetBlobPathFromUrl(string url, bool isFolder)
        {
            var path = isFolder ? GetDirectoryPathFromUrl(url) : GetFilePathFromUrl(url);

            var namesFolderWithoutName = path is null
                ? GetOutlineFromUrl(url).Length > 1
                : isFolder && path.StartsWith(Delimiter[0]);

            if (namesFolderWithoutName)
            {
                throw new ArgumentException($"The url '{WithoutQuery(url)}' names the folder without a name, or a folder in it, which cannot be addressed.", nameof(url));
            }

            return path;
        }

        protected virtual Task RaiseBlobDeletedEvent(string[] urls)
        {
            if (_eventPublisher != null)
            {
                var events = urls.Select(url =>
                new GenericChangedEntry<BlobEventInfo>(new BlobEventInfo
                {
                    Id = url,
                    Uri = url,
                    Provider = ProviderName
                }, EntryState.Deleted)).ToArray();

                return _eventPublisher.Publish(new BlobDeletedEvent(events));
            }

            return Task.CompletedTask;
        }

        public virtual async Task<BlobEntrySearchResult> SearchAsync(string folderUrl, string keyword)
        {
            var result = AbstractTypeFactory<BlobEntrySearchResult>.TryCreateInstance();

            if (!string.IsNullOrEmpty(folderUrl))
            {
                var container = GetBlobContainerClient(folderUrl);
                // Before the first request: c// would list the container's root again
                var prefix = GetBlobPathFromUrl(folderUrl, isFolder: true);

                if (await container.ExistsAsync())
                {
                    var internalBaseUri = container.Uri; // absoluteUri is escaped already
                    var publicBaseUri = GetPublicContainerUri(container.Name);
                    // Without the query, as at initialization. The public base carries the service's when no public url is set,
                    // and so does a folder url listed on it, which the Assets blade sends back here.
                    _logger.LogDebug(
                        "SearchAsync: folderUrl='{FolderUrl}', container='{Container}', internalBaseUri='{InternalBaseUri}', publicBaseUri='{PublicBaseUri}', publicUrlConfigured={PublicUrlConfigured}",
                        WithoutQuery(folderUrl),
                        container.Name,
                        internalBaseUri.GetLeftPart(UriPartial.Path),
                        publicBaseUri.GetLeftPart(UriPartial.Path),
                        _publicBaseUri != null);
                    if (!string.IsNullOrEmpty(keyword))
                    {
                        //Only whole container list allow search by prefix
                        prefix += keyword;
                    }

                    var containerProperties = await container.GetPropertiesAsync();

                    // Call the listing operation and return pages of the specified size.
                    var resultSegment = container.GetBlobsByHierarchyAsync(BlobTraits.None, BlobStates.None, Delimiter, prefix, CancellationToken.None).AsPages();

                    // Enumerate the blobs returned for each page.
                    await foreach (var blobPage in resultSegment)
                    {
                        // A hierarchical listing may return both virtual directories and blobs.
                        foreach (var blobHierarchyItem in blobPage.Values)
                        {
                            if (HasNoUrlToBeListedUnder(blobHierarchyItem))
                            {
                                continue;
                            }

                            if (blobHierarchyItem.IsPrefix)
                            {
                                var folder = ConvertToBlobFolder(blobHierarchyItem, publicBaseUri, internalBaseUri, containerProperties.Value);
                                result.Results.Add(folder);
                            }
                            else
                            {
                                var blobInfo = ConvertToBlobInfo(blobHierarchyItem.Blob, publicBaseUri, internalBaseUri);
                                //Do not return empty blob (created with directory because azure blob not support direct directory creation)
                                if (!string.IsNullOrEmpty(blobInfo.Name))
                                {
                                    result.Results.Add(blobInfo);
                                }
                            }
                        }
                    }
                }
            }
            else
            {
                // Call the listing operation and enumerate the result segment.
                var resultSegment = _blobServiceClient.GetBlobContainersAsync(prefix: keyword).AsPages();

                await foreach (var containerPage in resultSegment)
                {
                    var folders = containerPage.Values.Select(ConvertToBlobFolder);
                    result.Results.AddRange(folders);
                }
            }

            result.TotalCount = result.Results.Count;
            return result;
        }

        public virtual async Task CreateFolderAsync(BlobFolder folder)
        {
            var path = folder.Name;
            if (!string.IsNullOrEmpty(folder.ParentUrl))
            {
                // Before Uri resolves them, dot segments are refused: "https://…/c/x/%2e%2e/%2e%2e/other" would create
                // the folder in container "other". So are a parent "c//" and a folder in it, as wherever a url is read
                // as a folder.
                GetBlobPathFromUrl(folder.ParentUrl, isFolder: true);

                var parentUrl = folder.ParentUrl;
                if (TryGetAbsoluteUri(folder.ParentUrl, out var parentUri))
                {
                    // Relative to any other base, the url would stay absolute and its scheme would be read as the container name
                    if (FindRelativeUrlBaseUri(new Uri(parentUri.GetLeftPart(UriPartial.Path))) is null)
                    {
                        throw new ArgumentException($"The parent url '{WithoutQuery(folder.ParentUrl)}' is neither on the blob storage nor on the configured public url.", nameof(folder));
                    }

                    parentUrl = GetRelativeUrl(parentUri);
                }
                path = CombineFolderUrl(parentUrl, folder.Name);
            }

            // Before the container is created, so a name refused here creates nothing
            var directoryPath = GetDirectoryPathFromUrl(path);
            var container = await CreateContainerIfNotExists(path);

            if (!string.IsNullOrEmpty(directoryPath))
            {
                //Need upload empty blob because azure blob storage not support direct directory creation
                using var stream = new MemoryStream(Array.Empty<byte>());
                var keepFile = string.Join(Delimiter, directoryPath.TrimEnd(Delimiter[0]), FolderMarkerName);
                await container.GetBlockBlobClient(keepFile).UploadAsync(stream);
            }
        }

        /// <summary>
        /// The url of a folder in a parent folder. <see cref="UrlHelperExtensions.Combine"/> trims every "/" from the end
        /// of the parent, so <c>c/f//</c>, the folder a blob named <c>f//a.csv</c> is listed in, would lose its empty
        /// segment and the folder would be created in <c>c/f/</c>. A relative url may end with a "\" instead, which it
        /// splits at as well.
        /// </summary>
        private static string CombineFolderUrl(string parentUrl, string name)
        {
            if (string.IsNullOrWhiteSpace(name))
            {
                return parentUrl;
            }

            var separator = parentUrl.EndsWith(Delimiter[0]) || parentUrl.EndsWith('\\') ? string.Empty : Delimiter;

            return parentUrl + separator + name.TrimStart(Delimiter[0]);
        }

        public virtual void Move(string srcUrl, string destUrl)
        {
            MoveAsync(srcUrl, destUrl).GetAwaiter().GetResult();
        }

        public virtual Task MoveAsyncPublic(string srcUrl, string destUrl)
        {
            return MoveAsync(srcUrl, destUrl);
        }

        public virtual void Copy(string srcUrl, string destUrl)
        {
            MoveAsync(srcUrl, destUrl, true).GetAwaiter().GetResult();
        }

        public virtual Task CopyAsync(string srcUrl, string destUrl)
        {
            return MoveAsync(srcUrl, destUrl, true);
        }

        protected virtual Task MoveAsync(string oldUrl, string newUrl, bool isCopy = false)
        {
            var isFolderRename = IsFolderUrl(oldUrl);
            var oldPath = GetBlobPathFromUrl(oldUrl, isFolderRename);
            var newPath = GetBlobPathFromUrl(newUrl, isFolderRename);

            if (oldPath is null)
            {
                throw new ArgumentException($"The url '{WithoutQuery(oldUrl)}' names a container, which cannot be moved or copied.", nameof(oldUrl));
            }

            // The SDK drops a leading "/" from a name, so the blobs that "c//x" lists would be copied and deleted as "x…",
            // and with none listed the call would succeed having moved nothing. A folder url so named is refused already.
            if (oldPath.StartsWith(Delimiter[0]))
            {
                throw new ArgumentException($"The url '{WithoutQuery(oldUrl)}' names a blob with a leading '/', which the storage addresses without it.", nameof(oldUrl));
            }

            if (newPath is null && !isFolderRename)
            {
                throw new ArgumentException($"The url '{WithoutQuery(newUrl)}' names a container, which a blob cannot be moved or copied to.", nameof(newUrl));
            }

            // The blobs are listed and written in the source's container, so a destination in another one would be written there
            if (GetContainerNameFromUrl(oldUrl) != GetContainerNameFromUrl(newUrl))
            {
                throw new ArgumentException($"The url '{WithoutQuery(newUrl)}' is in another container than '{WithoutQuery(oldUrl)}': a blob is moved or copied within its container.", nameof(newUrl));
            }

            // As the SDK writes it: "c//g/a.csv/b" is written to "g/a.csv/b", under the source "g/a.csv"
            ValidateDestinationNotNestedInSource(oldPath, newPath?.TrimStart(Delimiter[0]));

            return MoveListedBlobsAsync(GetBlobContainerClient(oldUrl), oldPath, newPath, isFolderRename, isCopy);
        }

        private async Task MoveListedBlobsAsync(BlobContainerClient container, string oldPath, string newPath, bool isFolderRename, bool isCopy)
        {
            var moves = new List<(string SourceName, string TargetName)>();
            var names = container.GetBlobsAsync(BlobTraits.None, BlobStates.None, oldPath, CancellationToken.None).Select(x => x.Name);

            await foreach (var name in names)
            {
                // A file's name lists "report.csv.bak" beside "report.csv", which is left out. The blobs under
                // "report.csv/" are moved with it, since a folder url without its "/" names its folder that way:
                // vc-module-content copies a theme by such a url.
                if (!isFolderRename && name != oldPath && !name.StartsWith(oldPath + Delimiter, StringComparison.Ordinal))
                {
                    continue;
                }

                if (IsFolderMarkerAddressedAsAnotherBlob(name))
                {
                    continue;
                }

                // A listed name starts with the prefix it was listed by
                moves.Add((name, newPath + name[oldPath.Length..]));
            }

            // Every blob is checked before the first copy, so a refused one does not leave the move half done
            foreach (var (sourceName, targetName) in moves)
            {
                await ThrowIfCannotMove(sourceName, targetName, toContainerRoot: newPath is null);
            }

            await Task.WhenAll(moves.Select(x => MoveBlob(container, x.SourceName, x.TargetName, isCopy)));
        }

        private async Task ThrowIfCannotMove(string sourceName, string targetName, bool toContainerRoot)
        {
            ThrowIfDotSegment(sourceName);
            ThrowIfDotSegment(targetName);
            ThrowIfTargetIsAnotherBlob(sourceName, targetName, toContainerRoot);

            // CreateFolderAsync writes the marker without asking, so a list of allowed extensions without ".keep" would
            // otherwise make every folder created in the Assets blade impossible to move or copy
            if (IsFolderMarker(sourceName) && IsFolderMarker(targetName))
            {
                return;
            }

            if (!await _fileExtensionService.IsExtensionAllowedAsync(targetName))
            {
                throw new PlatformException($"File extension {Path.GetExtension(WithoutQuery(targetName))} is not allowed. Please contact administrator.");
            }
        }

        /// <summary>
        /// Refuses a target that the storage would write as another blob: the SDK drops a leading "/" from a name, so
        /// <c>f//a.csv</c> moved from <c>c/f/</c> to the container's root would land on <c>a.csv</c> with <c>f/a.csv</c>.
        /// A target named with a "/" by its destination, such as <c>c//g/a.csv</c>, is written as <c>g/a.csv</c>, as before.
        /// </summary>
        private static void ThrowIfTargetIsAnotherBlob(string sourceName, string targetName, bool toContainerRoot)
        {
            if (toContainerRoot && targetName.StartsWith(Delimiter[0]))
            {
                throw new ArgumentException($"The blob '{WithoutQuery(sourceName)}' cannot be moved or copied to the container's root as '{WithoutQuery(targetName)}': the storage writes a name without its leading '/', where another blob may be.");
            }
        }

        /// <summary>
        /// Copies a blob to a new name and, unless it is a copy, deletes the source.
        /// </summary>
        /// <remarks>
        /// Takes blob names, not urls: a name is decoded already, and read as a url it would be decoded again, so a blob
        /// named <c>a%20b.csv</c> would be taken for <c>a b.csv</c>, and a target named <c>foo%2Fbar/a.csv</c> would be
        /// written to <c>foo/bar/a.csv</c>, past the nested-destination check.
        /// </remarks>
        private static async Task MoveBlob(BlobContainerClient container, string sourceName, string targetName, bool isCopy)
        {
            var target = container.GetBlockBlobClient(targetName);
            var sourceBlob = container.GetBlockBlobClient(sourceName);

            // A target that holds a blob is left as it is, and so is its source. The SDK drops a leading "/" from a name,
            // so a target such as "/g/a.csv" may be its own source, which the copy would keep and the move then delete.
            if (target.Name == sourceBlob.Name || await HoldsABlobAsync(target) || !await sourceBlob.ExistsAsync())
            {
                return;
            }

            var copy = await target.StartCopyFromUriAsync(sourceBlob.Uri);
            await copy.WaitForCompletionAsync();

            // The operation completes on a failed or aborted copy too, without throwing, and the source would be
            // deleted with nothing in its place
            var copied = (await target.GetPropertiesAsync()).Value;
            if (copied.CopyId != copy.Id || copied.CopyStatus != CopyStatus.Success)
            {
                throw new PlatformException($"The blob '{WithoutQuery(sourceName)}' was not copied to '{WithoutQuery(targetName)}': the copy ended as {copied.CopyStatus}.");
            }

            if (!isCopy)
            {
                await sourceBlob.DeleteIfExistsAsync();
            }
        }

        /// <summary>
        /// Whether a blob is at the target, read as <see cref="BlobBaseClient.ExistsAsync"/> reads it. A target that a
        /// failed or aborted copy left behind holds no copy of its source, so a move that is repeated copies over it
        /// rather than skipping the blob and succeeding.
        /// </summary>
        private static async Task<bool> HoldsABlobAsync(BlockBlobClient target)
        {
            try
            {
                var properties = (await target.GetPropertiesAsync()).Value;

                return properties.CopyStatus is not (CopyStatus.Failed or CopyStatus.Aborted);
            }
            catch (RequestFailedException ex) when (ex.ErrorCode == BlobErrorCode.BlobNotFound || ex.ErrorCode == BlobErrorCode.ContainerNotFound)
            {
                return false;
            }
            catch (RequestFailedException ex) when (ex.ErrorCode == BlobErrorCode.BlobUsesCustomerSpecifiedEncryption)
            {
                return true;
            }
        }

        private static void ValidateDestinationNotNestedInSource(string sourcePrefix, string destinationPrefix)
        {
            // Reject a destination nested beneath the source. The source is listed in full before the first copy, but
            // its blobs and their targets overlap: a target may be a source that a move deletes at the same time, and
            // what the move leaves would depend on which copy runs first.
            if (IsDestinationNestedInSource(sourcePrefix, destinationPrefix))
            {
                throw new PlatformException($"Invalid destination '{WithoutQuery(destinationPrefix)}': cannot be nested within the source '{WithoutQuery(sourcePrefix)}'.");
            }
        }

        /// <summary>
        /// Returns true when <paramref name="destinationPrefix"/> is nested beneath
        /// <paramref name="sourcePrefix"/>. Azure blob names are case-sensitive, so the comparison
        /// is ordinal (case-sensitive) regardless of host OS.
        /// </summary>
        internal static bool IsDestinationNestedInSource(string sourcePrefix, string destinationPrefix)
        {
            if (string.IsNullOrEmpty(sourcePrefix) || string.IsNullOrEmpty(destinationPrefix))
            {
                return false;
            }

            var source = sourcePrefix.TrimEnd(Delimiter[0]);
            var destination = destinationPrefix.TrimEnd(Delimiter[0]);

            return destination.StartsWith(source + Delimiter, StringComparison.Ordinal);
        }

        #endregion IBlobStorageProvider Members

        #region IBlobUrlResolver Members

        public string GetAbsoluteUrl(string inputUrl)
        {
            ArgumentNullException.ThrowIfNull(inputUrl);

            // An absolute url every operation refuses keeps its own query and fragment, so it stays refused. The base's
            // query would replace the query that holds the name: "…/c/f/?1.csv", or the upload url
            // "…/c/f/?sv=…&sig=…/a.csv", would become the url of the folder "f/", which a removal takes whole.
            if (TryGetAbsoluteUri(inputUrl, out var absoluteUri) && PathEndsBeforeTheName(absoluteUri))
            {
                return absoluteUri.AbsoluteUri;
            }

            return GetAbsoluteUri(GetPublicBaseUri(), EscapeQueryStartingASegment(inputUrl)).AbsoluteUri;
        }

        /// <summary>
        /// A relative url whose first "#" or "?" begins a segment, or follows a "." or ".." segment, with that character
        /// and every later "#" and "?" escaped. Read as the start of a query or fragment, it would end the path where the
        /// name was to begin: <c>c/f/?1.csv</c> and <c>c/f/#1.csv</c> would give the url of the folder <c>f/</c>, the query
        /// of a base url would replace <c>?1.csv</c>, and <see cref="Uri"/> would resolve <c>c/f/..?1.csv</c> to the url
        /// of the container, and so <c>c/f/%2e%2e?1.csv</c>, since it decodes a segment before it resolves it. Escaped,
        /// the url names the blob every other operation reads in the relative url, but for whitespace at its end, which
        /// <see cref="Uri"/> trims from any url. After any other name the character still starts a query or fragment, so
        /// <c>a.csv?v=1</c> keeps its query.
        /// </summary>
        private static string EscapeQueryStartingASegment(string url)
        {
            var queryStart = url.IndexOfAny(_queryOrFragmentStarts);

            // GetAbsoluteUri returns an absolute url as it is
            if (queryStart < 0 || Uri.TryCreate(url.TrimStart(Delimiter[0]), UriKind.Absolute, out _))
            {
                return url;
            }

            var segmentStart = url.LastIndexOfAny(_relativeUrlSeparators, queryStart) + 1;
            if (Uri.UnescapeDataString(url[segmentStart..queryStart]) is not ("" or "." or ".."))
            {
                return url;
            }

            return url[..queryStart] + url[queryStart..].Replace("#", "%23").Replace("?", "%3F");
        }

        #endregion IBlobUrlResolver Members

        #region IAzureBlobUrlResolver Members

        /// <summary>
        /// True when the connection can sign a url: it holds an account key, or it is a service principal, which signs
        /// with a user delegation key. A shared access signature signs nothing.
        /// </summary>
        public virtual bool CanGenerateSasUrl => _signsWithUserDelegationKey || _blobServiceClient.CanGenerateAccountSasUri;

        public string GenerateSasUrl(string blobUrl, TimeSpan expiresIn)
        {
            if (_signsWithUserDelegationKey && expiresIn > MaxUserDelegationSasLifetime)
            {
                throw new ArgumentOutOfRangeException(nameof(expiresIn), expiresIn,
                    $"A url signed by a service principal is valid for {MaxUserDelegationSasLifetime.TotalDays} days at most.");
            }

            // A container url, or the url of the folder without a name, names no blob to sign; the SDK would throw an
            // ArgumentNullException for the blob name, which does not say which url
            var blobName = GetFilePathFromUrl(blobUrl)
                ?? throw new ArgumentException($"The url '{WithoutQuery(blobUrl)}' names no blob to sign a url for.", nameof(blobUrl));
            var containerName = GetContainerNameFromUrl(blobUrl);
            var blobClient = GetBlobContainerClient(blobUrl)
                .GetBlobClient(blobName);

            var sasBuilder = new BlobSasBuilder
            {
                BlobContainerName = containerName,
                BlobName = blobName,
                Resource = "b",
                ExpiresOn = DateTimeOffset.UtcNow.Add(expiresIn),
                // A url signed for an https endpoint does not open over plain http. An http endpoint is a local
                // emulator, which the signature must not lock out.
                Protocol = blobClient.Uri.Scheme == Uri.UriSchemeHttps ? SasProtocol.Https : SasProtocol.HttpsAndHttp,
            };

            sasBuilder.SetPermissions(BlobSasPermissions.Read);

            if (!_signsWithUserDelegationKey)
            {
                return blobClient.GenerateSasUri(sasBuilder).ToString();
            }

            var key = GetUserDelegationKey(sasBuilder.ExpiresOn);

            //A url signed by a key stops working when the key expires, so it does not claim to last longer
            if (sasBuilder.ExpiresOn > key.SignedExpiresOn)
            {
                sasBuilder.ExpiresOn = key.SignedExpiresOn;
            }

            return blobClient.GenerateUserDelegationSasUri(sasBuilder, key).ToString();
        }

        /// <summary>
        /// A user delegation key valid until the given time, or for at least five more days when the url asks for longer.
        /// One key signs every url of this provider until then, so a page of signed urls costs one request to the
        /// storage account rather than one per url.
        /// </summary>
        private UserDelegationKey GetUserDelegationKey(DateTimeOffset validUntil)
        {
            var now = DateTimeOffset.UtcNow;
            var longestNeeded = now.Add(MaxUserDelegationSasLifetime - _userDelegationKeyRenewal);
            var neededUntil = validUntil < longestNeeded ? validUntil : longestNeeded;

            var key = _userDelegationKey;
            if (key is not null && key.SignedExpiresOn >= neededUntil)
            {
                return key;
            }

            // The provider is a singleton: urls signed at once on a cold provider, or at the daily renewal, wait for
            // one request instead of each making its own. A failed request is not remembered, so each waiter makes its
            // own: signing is rare, and a remembered failure would outlast a short outage.
            lock (_userDelegationKeyLock)
            {
                key = _userDelegationKey;
                if (key is null || key.SignedExpiresOn < neededUntil)
                {
                    key = RenewUserDelegationKey(key, now);
                }
            }

            return key;
        }

        /// <summary>
        /// A new key, or the cached one when the request fails and the cached key still has
        /// <see cref="_minimumFallbackKeyLifetime"/> left. A url it signs expires with the key, sooner than asked, which
        /// beats no url while Entra ID or the storage account is down or unreachable.
        /// </summary>
        private UserDelegationKey RenewUserDelegationKey(UserDelegationKey cachedKey, DateTimeOffset now)
        {
            try
            {
                var key = RequestUserDelegationKey(now.Add(MaxUserDelegationSasLifetime));
                _userDelegationKey = key;

                return key;
            }
            // The clock is read again: the lock wait and the failed request with its retries can outlast the cached key
            catch (Exception ex) when (IsKeyRequestFailure(ex) && cachedKey is not null && cachedKey.SignedExpiresOn - DateTimeOffset.UtcNow >= _minimumFallbackKeyLifetime)
            {
                _logger.LogWarning(ex, "A new user delegation key could not be requested. Urls are signed with the current key, which expires at {UserDelegationKeyExpiresOn}", cachedKey.SignedExpiresOn);

                return cachedKey;
            }
        }

        // The storage account or Entra ID answered with an error, or could not be reached. Azure.Core reports a DNS
        // failure or a refused connection as a RequestFailedException with status 0, a connection dropped while the
        // response is read as an IOException, and a timeout as an OperationCanceledException, which Azure.Identity
        // does not wrap either. The request passes no cancellation token, so there a cancellation is the transport's
        // timeout. Once more than one attempt has thrown, the retry policy throws an AggregateException of them. The
        // types are what is checked: an override of RequestUserDelegationKey that throws one of them falls back too.
        private static bool IsKeyRequestFailure(Exception ex)
        {
            if (ex is AggregateException aggregate)
            {
                var innerExceptions = aggregate.Flatten().InnerExceptions;

                return innerExceptions.Count > 0 && innerExceptions.All(IsKeyRequestFailure);
            }

            return ex is RequestFailedException or AuthenticationFailedException or IOException or OperationCanceledException;
        }

        /// <summary>
        /// Requests a user delegation key from the storage account. An override returns a key or throws, never null.
        /// </summary>
        protected virtual UserDelegationKey RequestUserDelegationKey(DateTimeOffset expiresOn)
        {
            return _blobServiceClient.GetUserDelegationKey(startsOn: null, expiresOn: expiresOn).Value;
        }

        #endregion

        protected virtual BlobInfo ConvertToBlobInfo(BlobBaseClient blob, BlobProperties props, IDictionary<string, string> tags)
        {
            var blobInfo = AbstractTypeFactory<BlobInfo>.TryCreateInstance();

            // As the listing builds them. The SDK's Uri escapes more than a url needs, "a(1).csv" as "a%281%29.csv", so
            // code that compares this url with a listed one, as a search index does, would take them for two blobs.
            var container = _blobServiceClient.GetBlobContainerClient(blob.BlobContainerName);
            var urlPath = EscapeBlobName(blob.Name);
            var publicAbsoluteUri = GetListedUri(GetPublicContainerUri(container.Name), urlPath);
            var internalAbsoluteUri = GetListedUri(container.Uri, urlPath);
            var fileName = GetBlobFileName(blob.Name);

            blobInfo.Url = publicAbsoluteUri.AbsoluteUri;
            blobInfo.RelativeUrl = GetRelativeUrl(internalAbsoluteUri);
            blobInfo.Name = fileName;
            blobInfo.ContentType = props.ContentType.EmptyToNull() ?? MimeTypeResolver.ResolveContentType(fileName);
            blobInfo.Size = props.ContentLength;
            blobInfo.CreatedDate = props.CreatedOn.UtcDateTime;
            blobInfo.ModifiedDate = props.LastModified.UtcDateTime;

            return blobInfo;
        }

        protected virtual BlobInfo ConvertToBlobInfo(BlobItem blob, Uri publicBaseUri, Uri internalBaseUri)
        {
            var blobInfo = AbstractTypeFactory<BlobInfo>.TryCreateInstance();

            var urlPath = EscapeBlobName(blob.Name);
            var publicAbsoluteUri = GetListedUri(publicBaseUri, urlPath);
            var internalAbsoluteUri = GetListedUri(internalBaseUri, urlPath);
            var fileName = GetBlobFileName(blob.Name);

            blobInfo.Url = publicAbsoluteUri.AbsoluteUri;
            blobInfo.RelativeUrl = GetRelativeUrl(internalAbsoluteUri);
            blobInfo.Name = fileName;
            blobInfo.ContentType = blob.Properties.ContentType.EmptyToNull() ?? MimeTypeResolver.ResolveContentType(fileName);
            blobInfo.Size = blob.Properties.ContentLength ?? 0;
            blobInfo.CreatedDate = blob.Properties.CreatedOn!.Value.UtcDateTime;
            blobInfo.ModifiedDate = blob.Properties.LastModified?.UtcDateTime;

            return blobInfo;
        }

        protected virtual BlobFolder ConvertToBlobFolder(
            BlobHierarchyItem blobHierarchyItem,
            Uri publicBaseUri,
            Uri internalBaseUri,
            BlobContainerProperties containerProperties)
        {
            var folder = AbstractTypeFactory<BlobFolder>.TryCreateInstance();

            var urlPath = EscapeBlobName(blobHierarchyItem.Prefix);
            var publicAbsoluteUri = GetListedUri(publicBaseUri, urlPath);
            var internalAbsoluteUri = GetListedUri(internalBaseUri, urlPath);

            folder.Name = Uri.UnescapeDataString(GetOutlineFromRelativeUrl(urlPath).Last());
            folder.Url = publicAbsoluteUri.AbsoluteUri;
            folder.ParentUrl = GetParentUrl(publicBaseUri, urlPath);
            folder.RelativeUrl = GetRelativeUrl(internalAbsoluteUri);
            folder.ModifiedDate = folder.CreatedDate = containerProperties.LastModified.UtcDateTime;

            return folder;
        }

        protected virtual BlobFolder ConvertToBlobFolder(BlobContainerItem container)
        {
            var folder = AbstractTypeFactory<BlobFolder>.TryCreateInstance();

            var publicAbsoluteUri = GetAbsoluteUri(GetPublicBaseUri(), container.Name);
            var internalAbsoluteUri = GetAbsoluteUri(_blobServiceClient.Uri, container.Name);

            folder.Name = container.Name.Split(Delimiter).Last();
            folder.Url = publicAbsoluteUri.AbsoluteUri;
            folder.RelativeUrl = GetRelativeUrl(internalAbsoluteUri);
            folder.ModifiedDate = folder.CreatedDate = container.Properties.LastModified.UtcDateTime;

            return folder;
        }

        protected async Task<BlobContainerClient> CreateContainerIfNotExists(string blobUrl)
        {
            var container = GetBlobContainerClient(blobUrl);

            if (!await container.ExistsAsync())
            {
                var accessType = _allowBlobPublicAccess ? PublicAccessType.Blob : PublicAccessType.None;
                await container.CreateAsync(accessType);
            }

            return container;
        }

        protected BlockBlobClient GetBlockBlobClient(string blobUrl)
        {
            var filePath = GetFilePathFromUrl(blobUrl);
            var container = GetBlobContainerClient(blobUrl);
            var blob = container.GetBlockBlobClient(filePath);

            return blob;
        }

        protected BlobContainerClient GetBlobContainerClient(string blobUrl)
        {
            var containerName = GetContainerNameFromUrl(blobUrl);
            var container = _blobServiceClient.GetBlobContainerClient(containerName);

            return container;
        }

        /// <summary>
        /// Return outline folder from absolute or relative URL
        /// </summary>
        /// <param name="url"></param>
        /// <returns></returns>
        private string[] GetOutlineFromUrl(string url)
        {
            ThrowIfUrlHasDotSegment(url);

            if (TryGetAbsoluteUri(url, out var absoluteUri))
            {
                ThrowIfPathEndsBeforeTheName(absoluteUri, url);

                // Uri has turned a "\" written out into "/", so one here was encoded as "%5C". Azure Storage takes it
                // as part of the blob name, and so does a relative url, which is split before it is decoded. A container
                // name holding one is refused.
                return SplitOutline(Uri.UnescapeDataString(GetPathFromContainer(absoluteUri)), _absoluteUrlSeparators);
            }

            return SplitOutline(url, _relativeUrlSeparators);
        }

        /// <summary>
        /// Refuses an absolute url whose path ends with a "/" right before a fragment, or before a query that is not the
        /// query of a listed url. The path ends at the "#" or "?", so <c>…/c/f/#1.csv</c> would be read as the folder
        /// <c>f/</c>, which a removal or a move would take whole, and <c>…/c/#1.csv</c> as the container.
        /// <see cref="GetAbsoluteUrl"/> gave such a url for a name that starts with a "#" or "?", and so did the upload
        /// response of vc-module-assets, so urls saved earlier may have this form. A folder url listed on a SAS
        /// connection, or on a public url with a token, carries that query and is read as before.
        /// </summary>
        private void ThrowIfPathEndsBeforeTheName(Uri absoluteUri, string url)
        {
            if (PathEndsBeforeTheName(absoluteUri))
            {
                throw new ArgumentException($"The url '{WithoutQuery(url)}' has a '#' or '?' right after a '/', where its path ends: a blob name that starts with one is written as %23 or %3F.", nameof(url));
            }
        }

        private bool PathEndsBeforeTheName(Uri absoluteUri)
        {
            // Decoded, as the path is split: "…/c/f%2F#1.csv" is read as "f", which a move takes with the blobs under "f/"
            return Uri.UnescapeDataString(absoluteUri.AbsolutePath).EndsWith(Delimiter[0])
                && (absoluteUri.Fragment.Length > 0 || (absoluteUri.Query.Length > 0 && !IsQueryOfAListedUrl(absoluteUri.Query)));
        }

        /// <summary>
        /// The token of the SAS connection, which the SDK appends to the service's url, or the query of the public url,
        /// as the listing gives a url, compared as they are; or another signature, such as a token the connection had
        /// before. A signature in a url has its "/" encoded, so another query with one written out holds a name: the
        /// Admin Shell of vc-module-assets appends a file name to a listed folder url,
        /// <c>…/c/f/?sv=…&amp;sig=…/a.csv</c>, which names the folder.
        /// </summary>
        private bool IsQueryOfAListedUrl(string query)
        {
            return query == _blobServiceClient.Uri.Query
                || query == _publicBaseUri?.Query
                || (!query.Contains(Delimiter[0]) && query[1..].Split('&').Any(x => x.StartsWith("sig=", StringComparison.Ordinal)));
        }

        private static string[] GetOutlineFromRelativeUrl(string url)
        {
            ThrowIfUrlHasDotSegment(url);

            return SplitOutline(url, _relativeUrlSeparators);
        }

        /// <summary>
        /// The path of an absolute url from its container on. A url on a public url with a path, as the listing builds it
        /// (<c>https://cdn.example.com/static/c/f/a.csv</c>), has the container after that path; any other url has it first.
        /// </summary>
        private string GetPathFromContainer(Uri absoluteUri)
        {
            var path = absoluteUri.AbsolutePath;
            if (_publicRelativeBaseUri is not null && FindRelativeUrlBaseUri(absoluteUri) == _publicRelativeBaseUri)
            {
                // The base path ends with a delimiter, which the path keeps
                return path[(_publicRelativeBaseUri.AbsolutePath.Length - 1)..];
            }

            return path;
        }

        private static string[] SplitOutline(string relativeUrl, char[] separators)
        {
            var start = relativeUrl.StartsWith(Delimiter) ? 1 : 0;
            // A relative folder url may end with a "\", which it splits at as well
            var end = relativeUrl.Length > start && separators.Contains(relativeUrl[^1]) ? 1 : 0;

            return relativeUrl[start..^end].Split(separators); // name may be empty
        }

        private string GetContainerNameFromUrl(string url)
        {
            var containerName = GetOutlineFromUrl(url).First();
            // An absolute url's path is decoded before it is split: "https://account/..%2Fother/a.csv" names container ".."
            ThrowIfDotSegment(containerName);

            // The SDK escapes only a "%" in a container name, and its uri builder turns a "\" into a delimiter, so
            // "https://account/c%5Cx/a.csv" would address another container. An empty name addresses the account.
            if (!IsContainerName(containerName))
            {
                throw new ArgumentException($"The url '{WithoutQuery(url)}' names no valid container: a container name holds lowercase letters, digits and hyphens.", nameof(url));
            }

            return containerName;
        }

        /// <summary>
        /// A name of the characters Azure Storage allows in a container name, or one of its reserved containers. Its length
        /// and the placement of hyphens are left to the storage, which refuses a name that breaks them.
        /// </summary>
        private static bool IsContainerName(string name)
        {
            if (name is "$root" or "$web" or "$logs")
            {
                return true;
            }

            return name.Length > 0 && name.All(x => char.IsAsciiLetterLower(x) || char.IsAsciiDigit(x) || x == '-');
        }

        private string GetDirectoryPathFromUrl(string url)
        {
            var result = string.Join(Delimiter, GetOutlineFromUrl(url).Skip(1).ToArray());
            var directoryPath = !string.IsNullOrEmpty(result) ? DecodeBlobPath(url, result) : null;
            ThrowIfDotSegment(directoryPath);

            return directoryPath is null ? null : directoryPath + Delimiter;
        }

        private string GetFilePathFromUrl(string url)
        {
            var result = string.Join(Delimiter, GetOutlineFromUrl(url).Skip(1).ToArray());
            var filePath = !string.IsNullOrEmpty(result) ? DecodeBlobPath(url, result) : null;
            ThrowIfDotSegment(filePath);

            // The SDK drops a trailing "/" from a blob name, so "c/f/a.exe%2F" would pass the extension check as
            // "f/a.exe/" and be written as "f/a.exe"
            if (filePath is not null && filePath.EndsWith(Delimiter[0]))
            {
                throw new ArgumentException($"The url '{WithoutQuery(url)}' names a blob ending with a '/', which the storage would address without it.", nameof(url));
            }

            return filePath;
        }

        /// <summary>
        /// Decodes a blob path exactly once. The path of an absolute url is already decoded by <see cref="GetOutlineFromUrl"/>;
        /// decoding it again turns a blob named <c>a%20b.csv</c> into <c>a b.csv</c>. A path is not form data either:
        /// a <c>+</c> in it is a plus sign, never a space.
        /// </summary>
        private static string DecodeBlobPath(string url, string path)
        {
            return TryGetAbsoluteUri(url, out _) ? path : Uri.UnescapeDataString(path);
        }

        /// <summary>
        /// The last segment of a blob name. <see cref="Path.GetFileName(string)"/> would split at a "\" as well on Windows,
        /// which Azure Storage keeps as part of the name.
        /// </summary>
        private static string GetBlobFileName(string blobName)
        {
            return blobName[(blobName.LastIndexOf(Delimiter[0]) + 1)..];
        }

        private static bool IsFolderMarker(string blobName)
        {
            return GetBlobFileName(blobName) == FolderMarkerName;
        }

        /// <summary>
        /// A listed name ending with a "/": a folder marker such as VirtoCommerce 2.x wrote. The SDK drops the "/", so it
        /// would be removed or moved as the blob <c>f</c> beside its folder <c>f/</c>. It is left in place, and with it
        /// its folder stays listed.
        /// </summary>
        private static bool IsFolderMarkerAddressedAsAnotherBlob(string blobName)
        {
            return blobName.EndsWith(Delimiter[0]);
        }

        /// <summary>
        /// A name with a "." or ".." segment has no url to be listed under: Uri resolves the segment, so <c>f/../x.csv</c>
        /// would be listed as <c>x.csv</c>, and every operation refuses its url as written. Nor has a blob named with a
        /// leading "/", which a keyword "/" lists at the root: the SDK drops the "/", so <c>/a.csv</c> would be read,
        /// removed or moved as <c>a.csv</c>. A folder named so stays listed, since every operation that reads its url as
        /// a folder refuses it.
        /// </summary>
        private static bool HasNoUrlToBeListedUnder(BlobHierarchyItem item)
        {
            if (item.IsPrefix)
            {
                return HasDotSegment(item.Prefix);
            }

            return HasDotSegment(item.Blob.Name) || item.Blob.Name.StartsWith(Delimiter[0]);
        }

        // With the query of the public base, as the listing gives it
        private Uri GetPublicContainerUri(string containerName)
        {
            return GetAbsoluteUri(GetPublicBaseUri(), containerName + Delimiter);
        }

        /// <summary>
        /// The url of a listed name under its container's url.
        /// </summary>
        private static Uri GetListedUri(Uri containerUri, string escapedName)
        {
            return GetAbsoluteUri(containerUri, RelativeToBase(escapedName));
        }

        /// <summary>
        /// A name as a path relative to a base. <see cref="GetAbsoluteUri(Uri, string)"/> takes a url of any scheme as
        /// absolute, so a name at a container's root such as <c>Invoice:123.pdf</c> or <c>javascript:x</c> would become
        /// a url of its own scheme, which addresses no blob.
        /// </summary>
        private static string RelativeToBase(string name)
        {
            return "./" + name;
        }

        /// <summary>
        /// A blob name as a url path, which <see cref="DecodeBlobPath"/> reads back as that name. Only what a url would
        /// read otherwise is escaped: a "%" as the start of an escape, a "#" or "?" as the end of the path, a "\" as a
        /// delimiter, and the whitespace <see cref="Uri"/> trims from the end of a url, so <c>report.csv </c> is not
        /// listed under the url of <c>report.csv</c>. Any other name keeps the url it was always listed under: a space or
        /// tab inside a name was escaped by <see cref="Uri"/> to the same url already.
        /// </summary>
        private static string EscapeBlobName(string name)
        {
            return name
                .Replace("%", "%25")
                .Replace("#", "%23")
                .Replace("?", "%3F")
                .Replace("\\", "%5C")
                .Replace(" ", "%20")
                .Replace("\t", "%09")
                .Replace("\r", "%0D")
                .Replace("\n", "%0A");
        }

        private static void ThrowIfUrlHasDotSegment(string url)
        {
            if (!TryGetAbsoluteUri(url, out _))
            {
                ThrowIfDotSegment(url);

                return;
            }

            // Uri resolves "." and ".." segments of an absolute url, encoded ones included, so they show only in the path
            // as written. Written so, the path runs on to the end of a fragment and keeps the whitespace Uri trims from
            // the end of a url, which are cut: "…/c/f/..#x" and "…/c/f/.. " would pass as the segments "..#x" and ".. ".
            var writtenPath = new Uri(url, new UriCreationOptions { DangerousDisablePathAndQueryCanonicalization = true }).AbsolutePath;
            var fragmentStart = writtenPath.IndexOf('#');
            var path = fragmentStart < 0 ? writtenPath : writtenPath[..fragmentStart];

            ThrowIfDotSegment(path.TrimEnd(_whitespaceTrimmedFromAUrl));
        }

        /// <summary>
        /// A folder url ends with a delimiter. The query a url listed on a SAS connection carries is not part of its path:
        /// <c>Path.GetFileName</c> read <c>…/c/f/?sv=…&amp;sig=…</c> as a file.
        /// </summary>
        private static bool IsFolderUrl(string url)
        {
            var path = TryGetAbsoluteUri(url, out var absoluteUri) ? absoluteUri.AbsolutePath : url;

            return path.EndsWith(Delimiter[0]) || path.EndsWith('\\');
        }

        /// <summary>
        /// The url up to its query. A url listed on a SAS connection with no public url carries the connection's token
        /// there, so a log line or an exception message shows a url without it.
        /// </summary>
        private static string WithoutQuery(string url)
        {
            var queryStart = url.IndexOf('?');

            return queryStart < 0 ? url : url[..queryStart];
        }

        /// <summary>
        /// Reads an http or https url as absolute whether or not it is well-formed. <c>IsAbsoluteUrl</c> takes only a
        /// well-formed one, so a space, a "\" or a bracket written out made the url a relative path in container "https:".
        /// </summary>
        private static bool TryGetAbsoluteUri(string url, out Uri uri)
        {
            return Uri.TryCreate(url, UriKind.Absolute, out uri)
                && (uri.Scheme == Uri.UriSchemeHttps || uri.Scheme == Uri.UriSchemeHttp);
        }

        /// <summary>
        /// Refuses a path with a <c>.</c> or <c>..</c> segment, written out or percent-encoded. A request uri is
        /// normalized, so container <c>c</c> with blob <c>x/../../other/s.csv</c> is sent as <c>/other/s.csv</c>: a read,
        /// write, copy or delete would reach another container.
        /// </summary>
        private static void ThrowIfDotSegment(string path)
        {
            if (HasDotSegment(path))
            {
                throw new ArgumentException($"The blob path '{WithoutQuery(path)}' has a '.' or '..' segment, which would address a different blob or container.");
            }
        }

        private static bool HasDotSegment(string path)
        {
            return path is not null && path.Split(_relativeUrlSeparators).Any(x => Uri.UnescapeDataString(x) is "." or "..");
        }

        private static string GetParentUrl(Uri baseUri, string blobPrefix)
        {
            var baseUriString = baseUri.GetLeftPart(UriPartial.Path);
            var baseUriQuery = baseUri.Query;
            var result = GetParentUrl(baseUriString, blobPrefix, baseUriQuery);

            return result;
        }

        private static string GetParentUrl(string baseUri, string blobPrefix, string query = null)
        {
            var segments = GetOutlineFromRelativeUrl(blobPrefix);
            var parentPath = string.Join(Delimiter, segments.Take(segments.Length - 1));
            var result = GetAbsoluteUri(baseUri, RelativeToBase(parentPath), query).AbsoluteUri;

            return result;
        }

        private string GetRelativeUrl(Uri absoluteUri)
        {
            // A fragment as well: kept, it would become part of the relative url's last name, so the folder a parent
            // "…/c/f#x" names, "f/", would be created as "f#x/"
            if (!string.IsNullOrEmpty(absoluteUri.Query) || !string.IsNullOrEmpty(absoluteUri.Fragment))
            {
                absoluteUri = new Uri(absoluteUri.GetLeftPart(UriPartial.Path));
            }
            var result = GetRelativeUrlBaseUri(absoluteUri).MakeRelativeUri(absoluteUri).ToString();

            // Ensure the relative URL starts with a delimiter
            if (!result.StartsWith(Delimiter))
            {
                result = Delimiter + result;
            }

            return result;
        }

        private Uri GetRelativeUrlBaseUri(Uri absoluteUri)
        {
            return FindRelativeUrlBaseUri(absoluteUri) ?? _blobServiceClient.Uri;
        }

        /// <summary>
        /// Returns the base an absolute url is under: the blob service uri, or the public (CDN) base, since a url the
        /// listing built on that base comes back from the UI. Returns null when it is under neither. A url matches by
        /// scheme, host, port and path, so one on the public host with a scheme other than the configured PublicUrl's
        /// does not match.
        /// </summary>
        private Uri FindRelativeUrlBaseUri(Uri absoluteUri)
        {
            if (_blobServiceClient.Uri.IsBaseOf(absoluteUri))
            {
                return _blobServiceClient.Uri;
            }

            return _publicRelativeBaseUri?.IsBaseOf(absoluteUri) == true ? _publicRelativeBaseUri : null;
        }

        public static Uri GetAbsoluteUri(Uri baseUri, string inputUrl)
        {
            ArgumentNullException.ThrowIfNull(baseUri);
            ArgumentException.ThrowIfNullOrEmpty(inputUrl);

            var baseUriString = baseUri.GetLeftPart(UriPartial.Path);
            var baseUriQuery = baseUri.Query;
            var result = GetAbsoluteUri(baseUriString, inputUrl, baseUriQuery);

            return result;
        }

        private static Uri GetAbsoluteUri(string baseUri, string inputUrl, string query)
        {
            var result = GetAbsoluteUri(baseUri, inputUrl);

            // The query of the base, such as the token of a SAS connection or of a public url, goes only to a url on that
            // base: an absolute url given for another host is returned as it is, so the token is not handed to that host
            if (!string.IsNullOrEmpty(query) && IsOnBase(baseUri, result))
            {
                result = new UriBuilder(result) { Query = query }.Uri;
            }

            return result;
        }

        private static Uri GetAbsoluteUri(string baseUri, string inputUrl)
        {
            // base uri should be ended with delimiter. see tests
            if (!baseUri.EndsWith(Delimiter))
            {
                baseUri += Delimiter;
            }

            // do trim lead slash to prevent transform it to absolute file path on linux.
            if (Uri.TryCreate(inputUrl.TrimStart('/'), UriKind.Absolute, out var resultUri))
            {
                // If the input URL is already absolute, return it as is (with correct encoding)
                return resultUri;
            }

            if (inputUrl.StartsWith('/'))
            {
                inputUrl = "." + inputUrl;
            }
            else if (!inputUrl.StartsWith('.'))
            {
                inputUrl = "./" + inputUrl;
            }

            // If the input URL is relative, combine it with the base URI
            if (Uri.TryCreate(new Uri(baseUri), inputUrl, out resultUri))
            {
                return resultUri;
            }

            return new Uri(inputUrl);
        }

        // By scheme, host, port and path, as FindRelativeUrlBaseUri matches a url to its base
        private static bool IsOnBase(string baseUri, Uri uri)
        {
            return new Uri(baseUri.EndsWith(Delimiter) ? baseUri : baseUri + Delimiter).IsBaseOf(uri);
        }
    }
}
