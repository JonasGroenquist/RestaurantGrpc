using Grpc.Core;
using Microsoft.EntityFrameworkCore;
using RestaurantService.Data;
using RestaurantService.Protos;

namespace RestaurantService.Services;

public class RestaurantGrpcService(IDbContextFactory<RestaurantDbContext> dbFactory) : Restaurant.RestaurantBase
{
    // Everyone connected to the live orders stream. Static, so all connections share the same list.
    private static readonly List<IServerStreamWriter<OrderEvent>> Clients = [];

    // Only one request is handled at a time. This keeps the data correct when two people
    // send at once, and gRPC does not allow two writes to the same stream at the same time.
    private static readonly SemaphoreSlim Lock = new(1, 1);

    // ---------- Unary ----------

    public override async Task<OrderStatusReply> GetOrderStatus(GetOrderStatusRequest request, ServerCallContext context)
    {
        using var db = dbFactory.CreateDbContext();
        var order = await db.Orders.FirstOrDefaultAsync(o => o.Id == request.OrderId);
        if (order == null)
            throw new RpcException(new Status(StatusCode.NotFound, $"Order {request.OrderId} was not found."));

        return new OrderStatusReply { OrderId = order.Id, Status = order.Status };
    }

    // ---------- Bidirectional streaming ----------

    public override async Task LiveOrders(
        IAsyncStreamReader<OrderAction> requestStream,
        IServerStreamWriter<OrderEvent> responseStream,
        ServerCallContext context)
    {
        await AddClient(responseStream);
        try
        {
            // Runs once for every message the client sends, until it disconnects.
            await foreach (var request in requestStream.ReadAllAsync(context.CancellationToken))
            {
                await Lock.WaitAsync();
                try
                {
                    string? problem;
                    if (request.PlaceOrder != null)
                        problem = await PlaceOrder(request.PlaceOrder);
                    else if (request.UpdateStatus != null)
                        problem = await UpdateStatus(request.UpdateStatus);
                    else
                        problem = "Send either 'place_order' or 'update_status'.";

                    // A rejected request only goes back to the sender, and the stream stays open.
                    if (problem != null)
                        await responseStream.WriteAsync(new OrderEvent { Rejected = problem });
                }
                finally
                {
                    Lock.Release();
                }
            }
        }
        catch (Exception) when (context.CancellationToken.IsCancellationRequested)
        {
            // The client disconnected.
        }
        finally
        {
            await RemoveClient(responseStream);
        }
    }

    // Returns the reason the order was rejected, or null if it was saved.
    private async Task<string?> PlaceOrder(PlaceOrder request)
    {
        if (request.TableNumber < 1 || request.TableNumber > 100)
            return "The table number must be between 1 and 100.";
        if (request.Items.Count == 0)
            return "The order must have at least one item.";
        foreach (var item in request.Items)
        {
            if (string.IsNullOrWhiteSpace(item.Dish) || item.Dish.Length > 100)
                return "Each dish needs a name of at most 100 characters.";
            if (item.Dish.Contains('<') || item.Dish.Contains('>'))
                return "A dish name cannot contain < or >."; // Stops HTML/script tags (XSS).
            if (item.Quantity < 1 || item.Quantity > 99)
                return "The quantity must be between 1 and 99.";
        }

        var order = new OrderEntity { TableNumber = request.TableNumber, Status = OrderStatus.Pending };
        foreach (var item in request.Items)
            order.Items.Add(new OrderItemEntity { Dish = item.Dish, Quantity = item.Quantity });

        // EF Core sends the values as SQL parameters, which prevents SQL injection.
        using var db = dbFactory.CreateDbContext();
        db.Orders.Add(order);
        await db.SaveChangesAsync();

        var placed = new Order { Id = order.Id, TableNumber = order.TableNumber, Status = order.Status };
        placed.Items.AddRange(request.Items);
        await SendToEveryone(new OrderEvent { OrderPlaced = placed });
        return null;
    }

    // Returns the reason the update was rejected, or null if it was saved.
    private async Task<string?> UpdateStatus(UpdateStatus request)
    {
        using var db = dbFactory.CreateDbContext();
        var order = await db.Orders.FirstOrDefaultAsync(o => o.Id == request.OrderId);
        if (order == null)
            return $"Order {request.OrderId} was not found.";

        // Only the next step is allowed, e.g. Pending -> Preparing.
        if (request.Status != order.Status + 1 || order.Status == OrderStatus.Served)
            return $"An order cannot go from {order.Status} to {request.Status}.";

        order.Status = request.Status;
        await db.SaveChangesAsync();

        await SendToEveryone(new OrderEvent { StatusChanged = request });
        return null;
    }

    private static async Task SendToEveryone(OrderEvent orderEvent)
    {
        foreach (var client in Clients.ToList())
        {
            try
            {
                await client.WriteAsync(orderEvent);
            }
            catch (Exception)
            {
                Clients.Remove(client); // That client has disconnected.
            }
        }
    }

    private static async Task AddClient(IServerStreamWriter<OrderEvent> client)
    {
        await Lock.WaitAsync();
        Clients.Add(client);
        Lock.Release();
    }

    private static async Task RemoveClient(IServerStreamWriter<OrderEvent> client)
    {
        await Lock.WaitAsync();
        Clients.Remove(client);
        Lock.Release();
    }
}
