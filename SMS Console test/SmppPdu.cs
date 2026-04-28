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
}