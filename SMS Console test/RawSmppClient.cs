
using System;
using System.Collections.Concurrent;
using System.IO;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace EthioTelecomSMS
{
    class RawSmppClient : IDisposable
    {
        // ── SMPP command IDs ──────────────────────────────────────────────────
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

        // ── State ─────────────────────────────────────────────────────────────
        private TcpClient _tcp;
        private NetworkStream _stream;
        private int _sequence = 0;
        private readonly CancellationTokenSource _cts = new CancellationTokenSource();

        public bool Delivered { get; private set; }

        // Pending request map: sequence → awaiting TaskCompletionSource
        private readonly ConcurrentDictionary<int, TaskCompletionSource<SmppPdu>> _pending
            = new ConcurrentDictionary<int, TaskCompletionSource<SmppPdu>>();

        // Single-writer queue — prevents concurrent write corruption
        private readonly ConcurrentQueue<byte[]> _writeQueue = new ConcurrentQueue<byte[]>();
        private readonly SemaphoreSlim _writeTrigger = new SemaphoreSlim(0);

        // ── Public API ────────────────────────────────────────────────────────

        public async Task ConnectAsync(string host, int port)
        {
            Console.WriteLine($"Connecting to {host}:{port}...");
            _tcp = new TcpClient();
            await _tcp.ConnectAsync(host, port);
            _stream = _tcp.GetStream();
            Console.WriteLine("✅ Connected");
            StartWriteLoop();
            StartReadLoop();
        }

        public async Task<bool> BindTransceiverAsync(string systemId, string password)
        {
            using (var body = new MemoryStream())
            {
                SmppHelper.WriteCString(body, systemId);
                SmppHelper.WriteCString(body, password);
                SmppHelper.WriteCString(body, "");   // system_type
                body.WriteByte(0x34);                // interface_version 3.4
                body.WriteByte(0x00);                // addr_ton
                body.WriteByte(0x00);                // addr_npi
                SmppHelper.WriteCString(body, "");   // address_range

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
                SmppHelper.WriteCString(body, "");   // service_type
                body.WriteByte(0x00);                // source_addr_ton
                body.WriteByte(0x01);                // source_addr_npi
                SmppHelper.WriteCString(body, from);
                body.WriteByte(0x00);                // dest_addr_ton
                body.WriteByte(0x01);                // dest_addr_npi
                SmppHelper.WriteCString(body, to);
                body.WriteByte(0x00);                // esm_class
                body.WriteByte(0x00);                // protocol_id
                body.WriteByte(0x00);                // priority_flag
                SmppHelper.WriteCString(body, "");   // schedule_delivery_time
                SmppHelper.WriteCString(body, "");   // validity_period
                body.WriteByte(0x01);                // registered_delivery = 1
                body.WriteByte(0x00);                // replace_if_present
                body.WriteByte(0x00);                // data_coding
                body.WriteByte(0x00);                // sm_default_msg_id
                byte[] msgBytes = Encoding.ASCII.GetBytes(message);
                body.WriteByte((byte)msgBytes.Length);
                body.Write(msgBytes, 0, msgBytes.Length);

                Console.Write("Sending... ");
                var resp = await SendAndWaitAsync(SUBMIT_SM, body.ToArray());

                if (resp.Status == ESME_ROK)
                {
                    string msgId = SmppHelper.ReadCString(resp.Body, 0);
                    Console.WriteLine($"✓ Accepted (ID: {msgId})");
                    return msgId;
                }

                Console.WriteLine($"❌ Submit failed: 0x{resp.Status:X8}");
                return null;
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

        // ── Internal loops ────────────────────────────────────────────────────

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
                        var pdu = await ReadPduAsync(_cts.Token);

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

        // ── deliver_sm handler ────────────────────────────────────────────────

        private async Task HandleDeliverSmAsync(SmppPdu pdu)
        {
            try
            {
                int offset = 0;
                SmppHelper.ReadCString(pdu.Body, ref offset);  // service_type
                offset++;                                       // source_addr_ton
                offset++;                                       // source_addr_npi
                string src = SmppHelper.ReadCString(pdu.Body, ref offset);
                offset++;                                       // dest_addr_ton
                offset++;                                       // dest_addr_npi
                SmppHelper.ReadCString(pdu.Body, ref offset);  // destination_addr
                byte esmClass = pdu.Body[offset++];
                offset++;                                       // protocol_id
                offset++;                                       // priority_flag
                SmppHelper.ReadCString(pdu.Body, ref offset);  // schedule_delivery_time
                SmppHelper.ReadCString(pdu.Body, ref offset);  // validity_period
                offset++;                                       // registered_delivery
                offset++;                                       // replace_if_present
                offset++;                                       // data_coding
                offset++;                                       // sm_default_msg_id
                byte smLen = pdu.Body[offset++];
                string text = Encoding.ASCII.GetString(pdu.Body, offset, smLen);

                bool isDlr = (esmClass & 0x04) != 0;

                if (isDlr)
                {
                    string id = SmppHelper.ExtractField(text, "id:");
                    string stat = SmppHelper.ExtractField(text, "stat:");
                    string err = SmppHelper.ExtractField(text, "err:");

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
                    Console.WriteLine($"\n📨 Message received from {src}: {text}");
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"\n❌ Error processing message: {ex.Message}");
            }
            finally
            {
                // Always ACK regardless of parse outcome
                EnqueuePdu(DELIVER_SM_RESP, pdu.Sequence, new byte[] { 0x00 });
            }
        }

        // ── PDU send/receive primitives ───────────────────────────────────────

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

        private void EnqueuePdu(uint commandId, int sequence, byte[] body)
        {
            _writeQueue.Enqueue(SmppHelper.BuildPdu(commandId, 0, sequence, body));
            _writeTrigger.Release();
        }

        private async Task<SmppPdu> ReadPduAsync(CancellationToken ct)
        {
            byte[] header = await ReadExactAsync(16, ct);
            uint length = SmppHelper.ReadUInt32(header, 0);
            uint cmdId = SmppHelper.ReadUInt32(header, 4);
            uint status = SmppHelper.ReadUInt32(header, 8);
            uint seq = SmppHelper.ReadUInt32(header, 12);

            if (length < 16 || length > 65536)
                throw new IOException($"Invalid PDU length: {length}");

            int bodyLen = (int)length - 16;
            byte[] body = bodyLen > 0 ? await ReadExactAsync(bodyLen, ct) : new byte[0];
            return new SmppPdu(cmdId, status, (int)seq, body);
        }

        private async Task<byte[]> ReadExactAsync(int count, CancellationToken ct)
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

        // ── Utilities ─────────────────────────────────────────────────────────

        private static bool IsResponse(uint commandId) => (commandId & 0x80000000) != 0;
        private int NextSeq() => Interlocked.Increment(ref _sequence);

        public void Dispose()
        {
            _cts.Cancel();
            _writeTrigger.Dispose();
            _stream?.Dispose();
            _tcp?.Dispose();
        }
    }
}