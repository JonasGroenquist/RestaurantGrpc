using System.Threading.Channels;
using Grpc.Core;
using RestaurantService.Protos;

namespace RestaurantService.Services;

// Handles the gRPC calls. The actual work happens in KitchenService.
public class RestaurantGrpcService(KitchenService kitchen) : Restaurant.RestaurantBase
{
    public override async Task<OrderStatusReply> GetOrderStatus(
        GetOrderStatusRequest request, ServerCallContext context) =>
        await kitchen.GetStatusAsync(request.OrderId, context.CancellationToken)
        ?? throw new RpcException(new Status(StatusCode.NotFound, $"Order {request.OrderId} was not found."));

    public override async Task KitchenBoard(
        IAsyncStreamReader<BoardRequest> requestStream,
        IServerStreamWriter<BoardEvent> responseStream,
        ServerCallContext context)
    {
        var ct = context.CancellationToken;

        // gRPC allows only one write at a time per stream. Events caused by other people are
        // therefore queued here, and a single task sends them to this client.
        var outgoing = Channel.CreateUnbounded<BoardEvent>();
        await kitchen.ConnectAsync(outgoing.Writer, ct);
        var sending = SendEventsAsync(outgoing.Reader, responseStream, ct);

        try
        {
            await foreach (var request in requestStream.ReadAllAsync(ct))
            {
                var problem = request.ActionCase switch
                {
                    BoardRequest.ActionOneofCase.PlaceOrder => await kitchen.PlaceOrderAsync(request.PlaceOrder),
                    BoardRequest.ActionOneofCase.UpdateStatus => await kitchen.UpdateStatusAsync(request.UpdateStatus),
                    _ => "The message must contain 'place_order' or 'update_status'."
                };

                // A rejected request does not close the stream, so staff can simply try again.
                if (problem is not null)
                    outgoing.Writer.TryWrite(new BoardEvent { Rejected = new Rejected { Reason = problem } });
            }
        }
        catch (Exception) when (ct.IsCancellationRequested)
        {
            // The client disconnected, which is a normal way to leave.
        }
        finally
        {
            await kitchen.DisconnectAsync(outgoing.Writer);
            outgoing.Writer.TryComplete();
            await sending; // Send what is still queued before closing the stream.
        }
    }

    private static async Task SendEventsAsync(
        ChannelReader<BoardEvent> events, IServerStreamWriter<BoardEvent> stream, CancellationToken ct)
    {
        try
        {
            await foreach (var boardEvent in events.ReadAllAsync(ct))
                await stream.WriteAsync(boardEvent, ct);
        }
        catch (Exception) when (ct.IsCancellationRequested)
        {
            // The client disconnected.
        }
    }
}
