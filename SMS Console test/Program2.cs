using Inetlab.SMPP.PDU;
using System;
using System.Collections.Concurrent;
using System.IO;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace EthioTelecomSMS
{
    class SmppPdu
    {
        public uint CommandId { get; }
        public uint Status { get; }
        public int Sequence { get; }
        public byte[] Body { get; }

        public SmppPdu(uint commandId, uint status, int sequence, byte[] body)
        {
            CommandId = commandId;
            Status = status;
            Sequence = sequence;
            Body = body;
        }
    }

    class RawSmppClient : IDisposable
    {
        private TcpClient _tcp;
        private NetworkStream _stream;
        private int _sequence = 0;
        private CancellationTokenSource _cts = new CancellationTokenSource();
        public bool Delivered { get; private set; }

        private readonly ConcurrentDictionary<int, TaskCompletionSource<SmppPdu>> _pending
            = new ConcurrentDictionary<int, TaskCompletionSource<SmppPdu>>();

        private readonly ConcurrentQueue<byte[]> _writeQueue = new ConcurrentQueue<byte[]>();
        private readonly SemaphoreSlim _writeTrigger = new SemaphoreSlim(0);

        const uint BIND_TRANSCEIVER = 0x00000009;
        const uint BIND_TRANSCEIVER_RESP = 0x80000009;
        const uint SUBMIT_SM = 0x00000004;
        const uint SUBMIT_SM_RESP = 0x80000004;
        const uint DELIVER_SM = 0x00000005;
        const uint DELIVER_SM_RESP = 0x80000005;
        const uint ENQUIRE_LINK = 0x00000015;
        const uint ENQUIRE_LINK_RESP = 0x80000015;
        const uint UNBIND = 0x00000006;
        const uint UNBIND_RESP = 0x80000006;
        const uint ESME_ROK = 0x00000000;

        private bool IsResponse(uint id) => (id & 0x80000000) != 0;

        public async Task ConnectAsync(string host, int port)
        {
            _tcp = new TcpClient();
            await _tcp.ConnectAsync(host, port);
            _stream = _tcp.GetStream();
            Console.WriteLine($"Connecting to {host}:{port}...");
            Console.WriteLine("✅ Connected");
            StartWriteLoop();
            StartReadLoop();
        }

        private void StartWriteLoop()
        {
            _ = Task.Run(async () =>
            {
                while (!_cts.Token.IsCancellationRequested)
                {
                    try
                    {
                        await _writeTrigger.WaitAsync(_cts.Token);
                        while (_writeQueue.TryDequeue(out byte[] raw))
                        {
                            await _stream.WriteAsync(raw, 0, raw.Length);
                            await _stream.FlushAsync();
                        }
                    }
                    catch (OperationCanceledException) { break; }
                    catch (Exception ex)
                    {
                        Console.WriteLine($"Write error: {ex.Message}");
                        break;
                    }
                }
            });
        }

        private void StartReadLoop()
        {
            _ = Task.Run(async () =>
            {
                while (!_cts.Token.IsCancellationRequested)
                {
                    try
                    {
                        var pdu = await ReadPduFromStreamAsync(_cts.Token);

                        if (IsResponse(pdu.CommandId))
                        {
                            if (_pending.TryRemove(pdu.Sequence, out var tcs))
                                tcs.SetResult(pdu);
                        }
                        else
                        {
                            switch (pdu.CommandId)
                            {
                                case DELIVER_SM:
                                    await HandleDeliverSmAsync(pdu);
                                    break;
                                case ENQUIRE_LINK:
                                    EnqueuePdu(ENQUIRE_LINK_RESP, pdu.Sequence, new byte[0]);
                                    break;
                                case UNBIND:
                                    EnqueuePdu(UNBIND_RESP, pdu.Sequence, new byte[0]);
                                    Console.WriteLine("Disconnected from SMSC");
                                    break;
                            }
                        }
                    }
                    catch (OperationCanceledException) { break; }
                    catch (Exception ex)
                    {
                        Console.WriteLine($"Connection error: {ex.Message}");
                        foreach (var kvp in _pending)
                            kvp.Value.TrySetException(ex);
                        break;
                    }
                }
            });
        }

        private void EnqueuePdu(uint commandId, int sequence, byte[] body)
        {
            int length = 16 + body.Length;
            using (var ms = new MemoryStream(length))
            {
                WriteUInt32(ms, (uint)length);
                WriteUInt32(ms, commandId);
                WriteUInt32(ms, 0);
                WriteUInt32(ms, (uint)sequence);
                ms.Write(body, 0, body.Length);
                _writeQueue.Enqueue(ms.ToArray());
                _writeTrigger.Release();
            }
        }

        private async Task<SmppPdu> SendAndWaitAsync(uint commandId, byte[] body,
                                                      int timeoutMs = 10000)
        {
            int seq = NextSeq();
            var tcs = new TaskCompletionSource<SmppPdu>();
            _pending[seq] = tcs;

            EnqueuePdu(commandId, seq, body);

            var timeout = Task.Delay(timeoutMs);
            var done = await Task.WhenAny(tcs.Task, timeout);

            if (done == timeout)
            {
                _pending.TryRemove(seq, out _);
                throw new TimeoutException($"No response for command 0x{commandId:X8}");
            }

            return await tcs.Task;
        }

        public async Task<bool> BindTransceiverAsync(string systemId, string password)
        {
            using (var body = new MemoryStream())
            {
                WriteCString(body, systemId);
                WriteCString(body, password);
                WriteCString(body, "");
                body.WriteByte(0x34);
                body.WriteByte(0x00);
                body.WriteByte(0x00);
                WriteCString(body, "");

                var resp = await SendAndWaitAsync(BIND_TRANSCEIVER, body.ToArray());
                bool ok = resp.Status == ESME_ROK;
                Console.WriteLine(ok ? "✅ Bind successful" : $"❌ Bind failed: 0x{resp.Status:X8}");
                return ok;
            }
        }

        public async Task<string> SubmitSmAsync(string from, string to, string message)
        {
            using (var body = new MemoryStream())
            {
                WriteCString(body, "");
                body.WriteByte(0x00);          // source_addr_ton
                body.WriteByte(0x01);          // source_addr_npi
                WriteCString(body, from);
                body.WriteByte(0x00);          // dest_addr_ton
                body.WriteByte(0x01);          // dest_addr_npi
                WriteCString(body, to);
                body.WriteByte(0x00);          // esm_class
                body.WriteByte(0x00);          // protocol_id
                body.WriteByte(0x00);          // priority_flag
                WriteCString(body, "");        // schedule_delivery_time
                WriteCString(body, "");        // validity_period
                body.WriteByte(0x01);          // registered_delivery = 1
                body.WriteByte(0x00);          // replace_if_present
                body.WriteByte(0x00);          // data_coding
                body.WriteByte(0x00);          // sm_default_msg_id
                byte[] msgBytes = Encoding.ASCII.GetBytes(message);
                body.WriteByte((byte)msgBytes.Length);
                body.Write(msgBytes, 0, msgBytes.Length);

                Console.Write("Sending... ");
                var resp = await SendAndWaitAsync(SUBMIT_SM, body.ToArray());

                if (resp.Status == ESME_ROK)
                {
                    string msgId = ReadCString(resp.Body, 0);
                    Console.WriteLine($"✓ Accepted (ID: {msgId})");
                    return msgId;
                }

                Console.WriteLine($"❌ Submit failed: 0x{resp.Status:X8}");
                return null;
            }
        }

        private async Task HandleDeliverSmAsync(SmppPdu pdu)
        {
            try
            {
                int offset = 0;
                ReadCString(pdu.Body, ref offset);    // service_type
                offset++;                              // source_addr_ton
                offset++;                              // source_addr_npi
                ReadCString(pdu.Body, ref offset);     // source_addr
                offset++;                              // dest_addr_ton
                offset++;                              // dest_addr_npi
                ReadCString(pdu.Body, ref offset);     // destination_addr
                byte esmClass = pdu.Body[offset++];
                offset++;                              // protocol_id
                offset++;                              // priority_flag
                ReadCString(pdu.Body, ref offset);     // schedule_delivery_time
                ReadCString(pdu.Body, ref offset);     // validity_period
                offset++;                              // registered_delivery
                offset++;                              // replace_if_present
                offset++;                              // data_coding
                offset++;                              // sm_default_msg_id
                byte smLength = pdu.Body[offset++];
                string text = Encoding.ASCII.GetString(pdu.Body, offset, smLength);

                bool isDlr = (esmClass & 0x04) != 0;

                if (isDlr)
                {
                    string id = ExtractField(text, "id:");
                    string stat = ExtractField(text, "stat:");
                    string err = ExtractField(text, "err:");

                    if (stat.Equals("DELIVRD", StringComparison.OrdinalIgnoreCase))
                    {
                        Console.WriteLine($"\n📩 DLR received - ID: {id}, Status: Delivered, Error: {err}");
                        Console.WriteLine("✅✅✅ MESSAGE DELIVERED SUCCESSFULLY! ✅✅✅");
                        Delivered = true;
                    }
                    else
                    {
                        Console.WriteLine($"\n📩 DLR received - ID: {id}, Status: {stat}, Error: {err}");
                        Console.WriteLine($"⚠️ Message not delivered — stat:{stat} err:{err}");
                    }
                }
                else
                {
                    int offset2 = 0;
                    ReadCString(pdu.Body, ref offset2);
                    offset2++;
                    offset2++;
                    string src = ReadCString(pdu.Body, ref offset2);
                    Console.WriteLine($"\n📨 Message received from {src}: {text}");
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"\n❌ Error processing message: {ex.Message}");
            }
            finally
            {
                EnqueuePdu(DELIVER_SM_RESP, pdu.Sequence, new byte[] { 0x00 });
            }
        }

        public async Task UnbindAsync()
        {
            try
            {
                await SendAndWaitAsync(UNBIND, new byte[0], timeoutMs: 3000);
                Console.WriteLine("Disconnected from SMSC");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Unbind: {ex.Message}");
            }
        }

        private static string ExtractField(string text, string key)
        {
            int idx = text.IndexOf(key, StringComparison.OrdinalIgnoreCase);
            if (idx < 0) return "";
            int start = idx + key.Length;
            int end = text.IndexOf(' ', start);
            return end < 0 ? text.Substring(start) : text.Substring(start, end - start);
        }

        private async Task<SmppPdu> ReadPduFromStreamAsync(CancellationToken ct)
        {
            byte[] header = await ReadExactAsync(16, ct);
            uint length = ReadUInt32(header, 0);
            uint commandId = ReadUInt32(header, 4);
            uint status = ReadUInt32(header, 8);
            uint sequence = ReadUInt32(header, 12);

            if (length < 16 || length > 65536)
                throw new IOException($"Invalid PDU length: {length}");

            int bodyLen = (int)length - 16;
            byte[] body = bodyLen > 0 ? await ReadExactAsync(bodyLen, ct) : new byte[0];
            return new SmppPdu(commandId, status, (int)sequence, body);
        }

        private async Task<byte[]> ReadExactAsync(int count, CancellationToken ct = default)
        {
            byte[] buf = new byte[count];
            int read = 0;
            while (read < count)
            {
                int n = await _stream.ReadAsync(buf, read, count - read);
                if (n == 0) throw new IOException("Connection closed by SMSC");
                read += n;
            }
            return buf;
        }

        private int NextSeq() => Interlocked.Increment(ref _sequence);

        private static void WriteCString(Stream s, string v)
        {
            if (!string.IsNullOrEmpty(v)) { byte[] b = Encoding.ASCII.GetBytes(v); s.Write(b, 0, b.Length); }
            s.WriteByte(0x00);
        }

        private static string ReadCString(byte[] buf, int start)
        {
            int end = Array.IndexOf(buf, (byte)0, start);
            return end < 0 ? "" : Encoding.ASCII.GetString(buf, start, end - start);
        }

        private static string ReadCString(byte[] buf, ref int offset)
        {
            int end = Array.IndexOf(buf, (byte)0, offset);
            if (end < 0) { offset = buf.Length; return ""; }
            string s = Encoding.ASCII.GetString(buf, offset, end - offset);
            offset = end + 1;
            return s;
        }

        private static void WriteUInt32(Stream s, uint v)
        {
            s.WriteByte((byte)(v >> 24)); s.WriteByte((byte)(v >> 16));
            s.WriteByte((byte)(v >> 8)); s.WriteByte((byte)v);
        }

        private static uint ReadUInt32(byte[] b, int o)
            => ((uint)b[o] << 24) | ((uint)b[o + 1] << 16) | ((uint)b[o + 2] << 8) | b[o + 3];

        public void Dispose()
        {
            _cts.Cancel();
            _writeTrigger.Dispose();
            _stream?.Dispose();
            _tcp?.Dispose();
        }
    }

    class Program
    {
        static async Task Main(string[] args)
        {
            string smscIp = "10.204.181.70";
            int smscPort = 5019;
            string systemId = "9477";
            string password = "RdH$#477";
            string receiver = "912421463";
            string message = "Hello from C# SMPP test";

            using (var client = new RawSmppClient())
            {
                await client.ConnectAsync(smscIp, smscPort);

                if (!await client.BindTransceiverAsync(systemId, password))
                    return;

                string msgId = await client.SubmitSmAsync(systemId, receiver, message);
                if (msgId == null) return;

                Console.Write("Waiting for delivery receipt");
                int waited = 0;
                while (!client.Delivered && waited < 60)
                {
                    await Task.Delay(1000);
                    Console.Write(".");
                    waited++;
                }

                Console.WriteLine();
                await client.UnbindAsync();

                if (!client.Delivered)
                    Console.WriteLine("⚠️ Timeout — no DLR received");
            }
        }
    }
}