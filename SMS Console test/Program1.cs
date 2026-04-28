using System;
using System.Threading.Tasks;
using System.Threading;
using Inetlab.SMPP;
using Inetlab.SMPP.Common;
using Inetlab.SMPP.PDU;

namespace EthioTelecomSMS
{
    class Program
    {
        static bool delivered = false;

        static async Task Main(string[] args)
        {
            // Configuration - same as your Python code
            string smscIp = "10.204.181.70";
            int smscPort = 5019;
            string systemId = "9477";
            string password = "RdH$#477";
            string receiver = "945492552";  // Local format without country code
            string message = "Hello sec from C# SMPP test";

            using (var client = new SmppClient())
            {
                // Set up event handlers BEFORE binding
                client.evDeliverSm += OnDeliverSm;
                client.evDisconnected += OnDisconnected;

                Console.WriteLine($"Connecting to TO{smscIp}:{smscPort}...");

                // Connect to SMSC
                var connectResult = await client.ConnectAsync(smscIp, smscPort);
                if (client.Status != ConnectionStatus.Open)
                {
                    Console.WriteLine($"❌ Connection failed: {connectResult}");
                    return;
                }
                Console.WriteLine("✅ Connected");

                // Bind as Transceiver (same as Python's bind_transceiver)
                var bindResult = await client.BindAsync(systemId, password, ConnectionMode.Transceiver);
                if (client.Status != ConnectionStatus.Bound)
                {
                    Console.WriteLine($"❌ Bind failed: {bindResult}");
                    return;
                }
                Console.WriteLine("✅ Bind successful");

                // Send message with delivery receipt request
                Console.Write("Sending...");

                try
                {
                    // Create the submit SMS
                    var submitSm = SMS.ForSubmit()
                        .From(systemId, AddressTON.National, AddressNPI.ISDN)
                        .To(receiver, AddressTON.National, AddressNPI.ISDN)
                        .Text(message)
                        .DeliveryReceipt();  // registered_delivery=True in Python

                    // Submit and wait for response
                    var response = await client.SubmitAsync(submitSm);

                    // Check the response
                    if (response.Length > 0 && response[0].Header.Status == CommandStatus.ESME_ROK)
                    {
                        Console.Write($" ✓ Accepted (ID: {response[0].MessageId})");
                    }
                    else
                    {
                        Console.Write($" ❌ Submit failed");
                    }
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"\n❌ SMS submit failed: {ex.Message}");
                    return;
                }

                // Wait for delivery receipt (max 30 seconds)
                Console.Write("\nWaiting for delivery receipt");
                int waited = 0;
                while (!delivered && waited < 30)
                {
                    await Task.Delay(1000);
                    Console.Write(".");
                    waited++;
                }

                // Cleanup
                Console.WriteLine();
                await client.UnbindAsync();
                await client.DisconnectAsync();

                if (delivered)
                    Console.WriteLine("✅✅✅ MESSAGE DELIVERED SUCCESSFULLY! ✅✅✅");
                else
                    Console.WriteLine("⚠️ Delivery timeout or not delivered");
            }
        }

        private static void OnDeliverSm(object sender, DeliverSm data)
        {
            try
            {
                // Check if this is a delivery receipt
                if (data.MessageType == MessageTypes.SMSCDeliveryReceipt)
                {
                    // The Receipt class parses the delivery receipt automatically
                    string messageId = data.Receipt?.MessageId;
                    MessageState? deliveryStatus = data.Receipt?.State;
                    string errorCode = data.Receipt?.ErrorCode;

                    Console.WriteLine($"\n📩 DLR received - ID: {messageId}, Status: {deliveryStatus}, Error: {errorCode}");

                    // Check if delivered successfully (DELIVRD in your Python logs)
                    if (deliveryStatus == MessageState.Delivered)
                    {
                        Console.WriteLine("✅✅✅ MESSAGE DELIVERED SUCCESSFULLY! ✅✅✅");
                        delivered = true;
                    }
                    else
                    {
                        Console.WriteLine($"Delivery status: {deliveryStatus}, Error code: {errorCode}");
                    }
                }
                else
                {
                    // Handle regular incoming messages if needed
                    string messageText = data.MessageText;
                    Console.WriteLine($"\n📨 Message received from {data.SourceAddress}: {messageText}");
                }

                // FIXED: Send response back to SMSC - DeliverSmResp only takes sequence number
                // The status defaults to ESME_ROK (success)
                //  data.Response = new DeliverSmResp(data.Sequence);

                // If you wanted to set an error status, you would do:
                // data.Response = new DeliverSmResp(data.Sequence) { Header = { Status = CommandStatus.ESME_RX_T_APPN } };
            }
            catch (Exception ex)
            {
                Console.WriteLine($"\n❌ Error processing delivery receipt: {ex.Message}");

                // FIXED: Send error response back to SMSC
                var errorResponse = new DeliverSmResp();
                errorResponse.Header.Status = CommandStatus.ESME_RX_T_APPN;
                data.Response = errorResponse;
            }
        }

        // FIXED: OnDisconnected delegate signature for Inetlab.SMPP
        private static void OnDisconnected(object sender)
        {
            Console.WriteLine("\nDisconnected from SMSC");
        }
    }
}