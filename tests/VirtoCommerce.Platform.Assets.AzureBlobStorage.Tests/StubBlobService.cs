using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Web;
using System.Xml;
using System.Xml.Linq;
using Microsoft.Extensions.Options;
using Moq;
using VirtoCommerce.AssetsModule.Core.Services;
using VirtoCommerce.AzureBlobAssetsModule.Core;

namespace VirtoCommerce.AzureBlobAssetsModule.Tests;

/// <summary>
/// The answer to one request: its status, <c>x-ms-error-code</c>, an XML body and further headers, if any.
/// </summary>
internal sealed record StubResponse(HttpStatusCode Status, string ErrorCode = null, string Body = null, IReadOnlyDictionary<string, string> Headers = null);

/// <summary>
/// A blob service endpoint on the loopback interface that answers every request with one status and
/// <c>x-ms-error-code</c>, or with what a function returns for its request line, and records the request lines it was
/// sent. Lets a test see what the provider does with a storage error or a listing, and which paths it asks for,
/// without a storage account or an emulator.
/// </summary>
internal sealed class StubBlobService : IDisposable
{
    /// <summary>
    /// The time every response and every listed blob was last modified.
    /// </summary>
    public const string LastModified = "Thu, 01 Jan 2026 00:00:00 GMT";

    // The well-known Azurite account key: the provider needs a key to build its client, the stub never checks it
    private const string AccountKey = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

    private readonly List<TcpListener> _listeners = [];
    private readonly CancellationTokenSource _stopping = new();
    private readonly Func<string, StubResponse> _respond;

    public StubBlobService(HttpStatusCode status, string errorCode)
        : this(_ => new StubResponse(status, errorCode))
    {
    }

    public StubBlobService(Func<string, StubResponse> respond)
    {
        _respond = respond;
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        _listeners.Add(listener);
        Port = ((IPEndPoint)listener.LocalEndpoint).Port;

        // "localhost" resolves to ::1 first, and a refused connection there costs seconds before the client tries 127.0.0.1
        try
        {
            var listenerV6 = new TcpListener(IPAddress.IPv6Loopback, Port);
            listenerV6.Start();
            _listeners.Add(listenerV6);
        }
        catch (SocketException)
        {
            // No IPv6 loopback, or the port is taken there: host-style requests still arrive, only slower
        }

        foreach (var x in _listeners)
        {
            _ = AcceptAsync(x);
        }
    }

    /// <summary>
    /// Lists the given blobs and folders for any listing request, finds the container, and finds no blob.
    /// </summary>
    public static StubBlobService Listing(string[] blobNames, string[] folderPrefixes = null)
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

    /// <summary>
    /// Lists the given blobs for any listing request, and finds the container and any blob.
    /// </summary>
    public static StubBlobService ListingAndFinding(string[] blobNames)
    {
        var listing = ListBlobsXml(blobNames, []);

        return new StubBlobService(x => x.Contains("comp=list", StringComparison.Ordinal)
            ? new StubResponse(HttpStatusCode.OK, Body: listing)
            : new StubResponse(HttpStatusCode.OK));
    }

    /// <summary>
    /// Lists the given blobs that start with the listing's prefix, and finds the container. A blob is found while it
    /// exists: one of the given names, written by a copy, not yet deleted. A copy ends at once, with the given status,
    /// which the blob it wrote then reports. A given blob reports no copy, or a failed one when it is named in
    /// <paramref name="failedCopies"/>, as a copy that failed leaves its target behind. Container <c>c</c> only,
    /// host-style.
    /// </summary>
    public static StubBlobService Storing(string[] blobNames, string copyStatus = "success", string[] failedCopies = null)
    {
        // The status of the copy that wrote each blob found, null for a blob no copy wrote
        var existing = new ConcurrentDictionary<string, string>(blobNames.Select(x => KeyValuePair.Create("/c/" + x, failedCopies?.Contains(x) == true ? "failed" : null)));

        return new StubBlobService(x =>
        {
            var parts = x.Split(' ');
            var target = parts[1];

            // A request for a blob has no query; a listing or a container request has one
            if (target.Contains('?', StringComparison.Ordinal))
            {
                if (target.Contains("comp=list", StringComparison.Ordinal))
                {
                    var prefix = HttpUtility.ParseQueryString(target[target.IndexOf('?')..]).Get("prefix") ?? string.Empty;

                    return new StubResponse(HttpStatusCode.OK, Body: ListBlobsXml(blobNames.Where(name => name.StartsWith(prefix, StringComparison.Ordinal)).ToArray(), []));
                }

                return new StubResponse(parts[0] == "DELETE" ? HttpStatusCode.Accepted : HttpStatusCode.OK);
            }

            var path = Uri.UnescapeDataString(target);

            switch (parts[0])
            {
                case "HEAD" when existing.TryGetValue(path, out var status):
                    return new StubResponse(HttpStatusCode.OK, Headers: CopyHeaders(status));
                case "PUT":
                    existing[path] = copyStatus;
                    return new StubResponse(HttpStatusCode.Accepted, Headers: CopyHeaders(copyStatus));
                case "DELETE" when existing.TryRemove(path, out _):
                    return new StubResponse(HttpStatusCode.Accepted);
                default:
                    return new StubResponse(HttpStatusCode.NotFound, "BlobNotFound");
            }
        });
    }

    public int Port { get; }

    public string BlobEndpoint => $"http://127.0.0.1:{Port}/devstoreaccount1";

    /// <summary>
    /// The endpoint host-style, as an Azure account's: no account segment in the path, so the container comes first
    /// in every url the provider builds, a relative one included, and the url can be given back to it.
    /// </summary>
    public string HostStyleBlobEndpoint => $"http://localhost:{Port}";

    public string ConnectionString => $"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey={AccountKey};BlobEndpoint={BlobEndpoint};";

    public string HostStyleConnectionString => ConnectionString.Replace(BlobEndpoint, HostStyleBlobEndpoint);

    /// <summary>
    /// A shared access signature connection, host-style: the SDK appends the token to every request and to the urls the
    /// provider builds on the service's url.
    /// </summary>
    public string HostStyleSasConnectionString => HostStyleSasConnectionStringSignedWith("c2ln");

    public string HostStyleSasConnectionStringSignedWith(string signature) => $"BlobEndpoint={HostStyleBlobEndpoint};SharedAccessSignature={SasTokenSignedWith(signature)}";

    public static string SasTokenSignedWith(string signature) => $"sv=2022-11-02&ss=b&srt=co&sp=rwdl&se=2099-01-01T00:00:00Z&sig={signature}";

    /// <summary>
    /// The request lines received, such as <c>HEAD /devstoreaccount1/c/a.csv HTTP/1.1</c>.
    /// </summary>
    public ConcurrentQueue<string> RequestLines { get; } = new();

    /// <summary>
    /// The path of the <c>x-ms-copy-source</c> header of each copy request, with its request line's target:
    /// <c>/c/g/a.csv &lt;- /c/f/a.csv</c>.
    /// </summary>
    public ConcurrentQueue<string> Copies { get; } = new();

    /// <param name="isExtensionAllowed">Asked with each path the provider checks; every extension is allowed when null.</param>
    public AzureBlobProvider CreateProvider(bool hostStyle = false, string publicUrl = null, Func<string, bool> isExtensionAllowed = null, string connectionString = null)
    {
        var fileExtensionService = new Mock<IFileExtensionService>();
        fileExtensionService
            .Setup(x => x.IsExtensionAllowedAsync(It.IsAny<string>()))
            .ReturnsAsync((string x) => isExtensionAllowed?.Invoke(x) ?? true);
        var options = new AzureBlobOptions
        {
            ConnectionString = connectionString ?? (hostStyle ? HostStyleConnectionString : ConnectionString),
            PublicUrl = publicUrl,
        };

        return new AzureBlobProvider(Options.Create(options), fileExtensionService.Object, eventPublisher: null);
    }

    public void Dispose()
    {
        _stopping.Cancel();
        foreach (var x in _listeners)
        {
            x.Stop();
        }
        _stopping.Dispose();
    }

    // The SDK polls the target's properties until a copy of the id it started is no longer pending
    private static Dictionary<string, string> CopyHeaders(string copyStatus)
    {
        return copyStatus is null ? null : new Dictionary<string, string> { ["x-ms-copy-id"] = "1", ["x-ms-copy-status"] = copyStatus };
    }

    private static string ListBlobsXml(string[] blobNames, string[] folderPrefixes)
    {
        var blobs = blobNames.Select(x => new XElement("Blob",
            new XElement("Name", x),
            new XElement("Properties",
                new XElement("Creation-Time", LastModified),
                new XElement("Last-Modified", LastModified),
                new XElement("Etag", "0x1"),
                new XElement("Content-Length", 1),
                new XElement("BlobType", "BlockBlob"))));
        var folders = folderPrefixes.Select(x => new XElement("BlobPrefix", new XElement("Name", x)));

        var results = new XElement("EnumerationResults",
            new XAttribute("ServiceEndpoint", "http://localhost/"),
            new XAttribute("ContainerName", "c"),
            new XElement("Blobs", blobs.Concat(folders)),
            new XElement("NextMarker"));

        // A reader takes a CR written out for a line break and reads it as a LF, so a name ending with one is written as an entity
        var xml = new StringBuilder();
        using (var writer = XmlWriter.Create(xml, new XmlWriterSettings { OmitXmlDeclaration = true, NewLineHandling = NewLineHandling.Entitize }))
        {
            results.WriteTo(writer);
        }

        return xml.ToString();
    }

    private async Task AcceptAsync(TcpListener listener)
    {
        while (!_stopping.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await listener.AcceptTcpClientAsync(_stopping.Token);
            }
            catch (Exception ex) when (ex is OperationCanceledException or ObjectDisposedException or SocketException)
            {
                return;
            }

            _ = AnswerAsync(client);
        }
    }

    private async Task AnswerAsync(TcpClient client)
    {
        using (client)
        {
            var stream = client.GetStream();
            var request = await ReadHeadAsync(stream);
            var requestLineEnd = request.IndexOf("\r\n", StringComparison.Ordinal);
            if (requestLineEnd < 0)
            {
                return;
            }

            var requestLine = request[..requestLineEnd];
            RequestLines.Enqueue(requestLine);

            var copySource = request.Split("\r\n").FirstOrDefault(x => x.StartsWith("x-ms-copy-source:", StringComparison.OrdinalIgnoreCase));
            if (copySource is not null)
            {
                Copies.Enqueue($"{requestLine.Split(' ')[1]} <- {new Uri(copySource["x-ms-copy-source:".Length..].Trim()).AbsolutePath}");
            }

            var answer = _respond(requestLine);
            var body = answer.Body is null ? [] : Encoding.UTF8.GetBytes(answer.Body);
            var contentType = answer.Body is null ? null : "Content-Type: application/xml\r\n";
            var headers = answer.Headers is null ? null : string.Concat(answer.Headers.Select(x => $"{x.Key}: {x.Value}\r\n"));
            var head = $"HTTP/1.1 {(int)answer.Status} Stub\r\nx-ms-error-code: {answer.ErrorCode}\r\nx-ms-request-id: {Guid.NewGuid()}\r\nLast-Modified: {LastModified}\r\nETag: \"0x1\"\r\n{contentType}{headers}Content-Length: {body.Length}\r\nConnection: close\r\n\r\n";
            await stream.WriteAsync(Encoding.ASCII.GetBytes(head));
            await stream.WriteAsync(body);
        }
    }

    // The provider's requests carry no body that matters here, so the head is all there is to read
    private static async Task<string> ReadHeadAsync(NetworkStream stream)
    {
        var head = new StringBuilder();
        var buffer = new byte[4096];

        while (!head.ToString().Contains("\r\n\r\n", StringComparison.Ordinal))
        {
            var read = await stream.ReadAsync(buffer);
            if (read == 0)
            {
                break;
            }

            head.Append(Encoding.ASCII.GetString(buffer, 0, read));
        }

        return head.ToString();
    }
}
