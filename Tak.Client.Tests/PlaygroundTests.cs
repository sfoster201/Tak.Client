using dpp.cot;

namespace TheBentern.Tak.Client.Tests;

[TestFixture]
public class PlaygroundTests
{
    [Test]
    public async Task End2End()
    {
        //var takClient = new TakClient(@"C:\Users\Meadors\Downloads\atak.zip");
        var takClient = new TakClient(@"C:\Users\sfoster\Documents\tak.client\enrollmentDPsfoster.zip");
        await takClient.ListenAsync(cotEventHandler);
    }

    private async Task cotEventHandler(Event arg)
    {
        await Task.CompletedTask;
        System.Diagnostics.Debug.WriteLine($"Received CoT message with type: {arg.Type} at {System.DateTime.Now}");
        Console.WriteLine($"Received CoT message with type: {arg.Type} at {System.DateTime.Now}");
    }
}