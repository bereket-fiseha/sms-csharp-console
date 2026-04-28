using System;
using System.IO;
using System.Text;

namespace EthioTelecomSMS
{
    static class SmppHelper
    {
        // ── C-string (null-terminated) ────────────────────────────────────────

        public static void WriteCString(Stream s, string value)
        {
            if (!string.IsNullOrEmpty(value))
            {
                byte[] b = Encoding.ASCII.GetBytes(value);
                s.Write(b, 0, b.Length);
            }
            s.WriteByte(0x00);
        }

        public static string ReadCString(byte[] buf, int start)
        {
            int end = Array.IndexOf(buf, (byte)0, start);
            return end < 0 ? "" : Encoding.ASCII.GetString(buf, start, end - start);
        }

        public static string ReadCString(byte[] buf, ref int offset)
        {
            int end = Array.IndexOf(buf, (byte)0, offset);
            if (end < 0) { offset = buf.Length; return ""; }
            string s = Encoding.ASCII.GetString(buf, offset, end - offset);
            offset = end + 1;
            return s;
        }

        // ── Big-endian uint32 ─────────────────────────────────────────────────

        public static void WriteUInt32(Stream s, uint value)
        {
            s.WriteByte((byte)(value >> 24));
            s.WriteByte((byte)(value >> 16));
            s.WriteByte((byte)(value >> 8));
            s.WriteByte((byte)value);
        }

        public static uint ReadUInt32(byte[] buf, int offset)
            => ((uint)buf[offset] << 24)
             | ((uint)buf[offset + 1] << 16)
             | ((uint)buf[offset + 2] << 8)
             | buf[offset + 3];

        // ── DLR text field extractor ──────────────────────────────────────────

        /// <summary>
        /// Extracts a named field from a DLR text string.
        /// e.g. ExtractField("id:123 stat:DELIVRD err:000", "stat:") → "DELIVRD"
        /// </summary>
        public static string ExtractField(string text, string key)
        {
            int idx = text.IndexOf(key, StringComparison.OrdinalIgnoreCase);
            if (idx < 0) return "";
            int start = idx + key.Length;
            int end = text.IndexOf(' ', start);
            return end < 0 ? text.Substring(start) : text.Substring(start, end - start);
        }

        // ── PDU serialiser ────────────────────────────────────────────────────

        /// <summary>
        /// Builds a complete SMPP PDU byte array from header fields + body.
        /// </summary>
        public static byte[] BuildPdu(uint commandId, uint status, int sequence, byte[] body)
        {
            int length = 16 + body.Length;
            using (var ms = new MemoryStream(length))
            {
                WriteUInt32(ms, (uint)length);
                WriteUInt32(ms, commandId);
                WriteUInt32(ms, status);
                WriteUInt32(ms, (uint)sequence);
                ms.Write(body, 0, body.Length);
                return ms.ToArray();
            }
        }
    }
}