using System;
using System.Threading.Tasks;

namespace EthioTelecomSMS
{
    class Program
    {
        static async Task Main(string[] args)
        {
            const string SmscIp = "10.204.181.70";
            const int SmscPort = 5019;
            const string SystemId = "9477";
            const string Password = "RdH$#477";
            const string Receiver = "0988225838";
            var timenow =  DateTime.Now.ToString("yyyy-MM-dd HH-mm-ss"); 
             string Message = $"New Sms Test {timenow} from C# SMPP test";
            const int DlrTimeoutSeconds = 60;

            using (var client = new RawSmppClient())
            {
                await client.ConnectAsync(SmscIp, SmscPort);

                if (!await client.BindTransceiverAsync(SystemId, Password))
                    return;

                string msgId = await client.SubmitSmAsync(SystemId, Receiver, Message);
                if (msgId == null) return;

                Console.Write("Waiting for delivery receipt");
                for (int i = 0; i < DlrTimeoutSeconds && !client.Delivered; i++)
                {
                    await Task.Delay(1000);
                    Console.Write(".");
                }

                Console.WriteLine();
                await client.UnbindAsync();

                if (!client.Delivered)
                    Console.WriteLine("⚠️ Timeout — no DLR received");
            }
        }
    }
}