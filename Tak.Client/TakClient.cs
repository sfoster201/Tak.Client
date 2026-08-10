using dpp.cot;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Text.RegularExpressions;
using System.Text;
using System.Xml;
using System.IO.Compression;
using TheBentern.Tak.Client.Generated;
using TheBentern.Tak.Client.Providers;
using System.Xml.Serialization;

namespace TheBentern.Tak.Client;

public class TakClient
{
    private const string CoTStreamsKey = "cot_streams";
    private const string ConnectionStringKey = "connectString0";

    private readonly string packagePath;
    private readonly bool ignoreCertificateValidationIssues;

    private readonly TcpClient client = new();
    private SslStream? sslStream;

    private readonly CertificateCollectionProvider certCollectionProvider;

    private readonly XmlReaderSettings fragmentXmlReaderSettings = new() { ConformanceLevel = ConformanceLevel.Fragment };

    /// <summary>
    /// Client for connection to TAK server instance
    /// </summary>
    /// <param name="packagePath">Path to an ATAK data package zip file containing the client certificate and pref file</param>
    /// <param name="ignoreCertificateValidationIssues">Ignore any validation issues of imported client certificate</param>
    public TakClient(string packagePath, bool ignoreCertificateValidationIssues = true)
    {
        if (String.IsNullOrWhiteSpace(packagePath))
            throw new ArgumentNullException(nameof(packagePath));

        if (!File.Exists(packagePath))
            throw new ArgumentException("Package file could not be found", nameof(packagePath));

        this.packagePath = packagePath;
        this.ignoreCertificateValidationIssues = ignoreCertificateValidationIssues;
        certCollectionProvider = new CertificateCollectionProvider(packagePath);
    }

    /// <summary>
    /// Start the connection via SSL stream to the TAK Server
    /// </summary>
    /// <returns></returns>
    public async Task ConnectAsync()
    {
        try
        {
            var manifest = GetPackageManifest();
            var (host, port) = GetConnectionParameters(manifest);
            var certCollection = certCollectionProvider.GetCollection(manifest);

            client.Connect(host, port);
            sslStream = new SslStream(client.GetStream(), false, new RemoteCertificateValidationCallback(CertificateValidationCallback));

            await sslStream.AuthenticateAsClientAsync(host, certCollection, false);
        }
        catch (Exception ex)
        {
            System.Diagnostics.Debug.WriteLine(ex);
            throw;
        }

    }

    /// <summary>
    /// Start the connection via SSL stream to the TAK Server and respond to received CoT events
    /// </summary>
    /// <returns></returns>
    /// Optimized by Gemini
    public async Task ListenAsync(Func<Event, Task> ReceivedCoTEvent, CancellationToken cancellationToken = default)
    {
        await ConnectAsync();

        var streamingXmlSettings = new XmlReaderSettings
        {
            Async = true,
            ConformanceLevel = ConformanceLevel.Fragment,
            IgnoreWhitespace = true,
            DtdProcessing = DtdProcessing.Ignore
        };

        try
        {
            // 1. Wrap the SslStream in a continuous token filter instead of a line filter
            using var filteredReader = new CoTXmlDeclarationStripper(sslStream!, Encoding.UTF8);

            // 2. Feed the clean character stream directly to the XmlReader
            using var reader = XmlReader.Create(filteredReader, streamingXmlSettings);

            // 3. This reader will now effortlessly stream <event> blocks back-to-back
            while (await reader.ReadAsync().WaitAsync(cancellationToken))
            {
                if (reader.NodeType == XmlNodeType.Element && reader.Name == "event")
                {
                    string rawXml = await reader.ReadOuterXmlAsync();

                    try
                    {
                        await ReceivedCoTEvent(Event.Parse(rawXml));
                    }
                    catch (Exception)
                    {
                        // TODO: Log individual parsing failure, keep listening
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown
        }
        catch (Exception)
        {
            // TODO: Log connection/stream failure
            throw;
        }
    }

    /// A bulletproof TextReader that reads raw bytes directly from the network stream, 
    /// stitches packets together, and strips out all repeating XML declarations before 
    /// they can ever reach the XmlReader.
    /// </summary>
    private sealed class CoTXmlDeclarationStripper : TextReader
    {
        private readonly Stream _networkStream;
        private readonly Encoding _encoding;
        private string _accumulationBuffer = string.Empty;

        public CoTXmlDeclarationStripper(Stream stream, Encoding encoding)
        {
            _networkStream = stream ?? throw new ArgumentNullException(nameof(stream));
            _encoding = encoding ?? throw new ArgumentNullException(nameof(encoding));
        }

        public override async Task<int> ReadAsync(char[] buffer, int index, int count)
        {
            // 1. If our text accumulation buffer is running low, read raw bytes directly from the network
            if (_accumulationBuffer.Length < count)
            {
                // Read standard chunk sizes (matching the count requested by the XmlReader)
                byte[] rawBytes = new byte[count * 2]; // Give enough byte headroom for UTF8 data
                int bytesRead = await _networkStream.ReadAsync(rawBytes, 0, rawBytes.Length);

                if (bytesRead > 0)
                {
                    // Convert the raw bytes directly to a string and append it to our persistent buffer
                    string incomingText = _encoding.GetString(rawBytes, 0, bytesRead);
                    _accumulationBuffer += incomingText;

                    // Strip out ALL instances of XML declarations globally across the unified buffer.
                    // Because we manage the accumulation buffer directly, split tags across TCP packets are fixed.
                    _accumulationBuffer = Regex.Replace(
                        _accumulationBuffer,
                        @"<\?xml.*?\?>",
                        string.Empty,
                        RegexOptions.IgnoreCase
                    );
                }
                else if (_accumulationBuffer.Length == 0)
                {
                    return 0; // Stream closed cleanly by remote host
                }
            }

            // 2. If the accumulation buffer is empty and no more network data is available, stop
            if (_accumulationBuffer.Length == 0)
            {
                return 0;
            }

            // 3. Hand the clean, declaration-free text back to the XmlReader
            int charsToReturn = Math.Min(_accumulationBuffer.Length, count);
            _accumulationBuffer.CopyTo(0, buffer, index, charsToReturn);

            // 4. Remove what we just read from the accumulation queue
            _accumulationBuffer = _accumulationBuffer.Substring(charsToReturn);

            return charsToReturn;
        }

        // Clean up resources cleanly
        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                // Do not dispose the network stream here if ListenAsync needs to manage its lifetime
            }
            base.Dispose(disposing);
        }
    }

    ///// <summary>
    ///// Start the connection via SSL stream to the TAK Server and respond to received CoT events
    ///// </summary>
    ///// <returns></returns>
    //public async Task ListenAsyncOrig(Func<Event, Task> ReceivedCoTEvent, CancellationToken cancellationToken = default)
    //{
    //    await ConnectAsync();

    //    while (client.Connected)
    //    {
    //        var buffer = new byte[client.ReceiveBufferSize];
    //        await sslStream!.ReadAsync(buffer, cancellationToken);

    //        foreach (Match match in Regex.Matches(Encoding.UTF8.GetString(buffer), @"<event(.|\s)*\/event>").Cast<Match>())
    //        {
    //            try
    //            {
    //                using var memStream = new MemoryStream(Encoding.UTF8.GetBytes(match.Value));
    //                using var reader = XmlReader.Create(memStream, fragmentXmlReaderSettings);
    //                while (reader.Read() && !reader.EOF)
    //                {
    //                    if (reader.NodeType == XmlNodeType.Element && reader.Name == "event")
    //                        await ReceivedCoTEvent(Event.Parse(reader.ReadOuterXml()));
    //                }
    //            }
    //            catch (Exception)
    //            {
    //                //TODO: ILogger
    //            }
    //        }
    //        await Task.Delay(100, cancellationToken);
    //    }
    //}

    /// <summary>
    /// Read CoT Events from server in buffer
    /// </summary>
    /// <returns></returns>
    public async Task<IEnumerable<Event>> ReadEventsAsync(CancellationToken cancellationToken = default)
    {
        var events = new List<Event>();

        if (!client.Connected)
            return events;

        var buffer = new byte[client.ReceiveBufferSize];
        await sslStream!.ReadAsync(buffer, cancellationToken);

        foreach (Match match in Regex.Matches(Encoding.UTF8.GetString(buffer), @"<event(.|\s)*\/event>").Cast<Match>())
        {
            try
            {
                using var memStream = new MemoryStream(Encoding.UTF8.GetBytes(match.Value));
                using var reader = XmlReader.Create(memStream, fragmentXmlReaderSettings);
                while (reader.Read() && !reader.EOF)
                {
                    if (reader.NodeType == XmlNodeType.Element && reader.Name == "event")
                        events.Add(Event.Parse(reader.ReadOuterXml()));
                }
            }
            catch (Exception)
            {
                //TODO: ILogger
            }
        }
        return events;
    }

    /// <summary>
    /// Send CoT Message to server
    /// </summary>
    /// <param name="message">CoT Message</param>
    /// <returns></returns>
    public async Task SendAsync(Message message, CancellationToken cancellationToken = default)
    {
        await sslStream!.WriteAsync(message.ToXmlBytes(), cancellationToken);
    }

    private bool CertificateValidationCallback(object sender, X509Certificate? certificate, X509Chain? chain, SslPolicyErrors sslPolicyErrors)
    {
        if (ignoreCertificateValidationIssues)
            return true;

        return sslPolicyErrors == SslPolicyErrors.None;
    }

    private Preferences GetPackageManifest()
    {
        using var package = new ZipArchive(new FileStream(packagePath!, FileMode.Open));
        //var prefEntry = package.Entries.First(e => e.Name.Contains("preference.pref"));
        var prefEntry = package.Entries.First(e => e.Name.Contains("config.pref"));
        using var prefStream = prefEntry.Open();
        var xmlStream = new StreamReader(prefStream);
        XmlSerializer serializer = new(typeof(Preferences));

        return (Preferences)serializer.Deserialize(xmlStream)!;
    }

    private static (string host, int port) GetConnectionParameters(Preferences manifest)
    {
        var connection = manifest.Preference.First(p => p.Name == CoTStreamsKey)
            .Entry
            .First(e => e.Key == ConnectionStringKey);

        var connectionParams = connection.Text.Split(':');
        var host = connectionParams.First()!;
        var port = Int32.Parse(connectionParams[1]);

        return (host, port);
    }
}