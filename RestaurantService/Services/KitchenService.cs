using System.Threading.Channels;
using Google.Protobuf.WellKnownTypes;
using Microsoft.EntityFrameworkCore;
using RestaurantService.Data;
using RestaurantService.Protos;

namespace RestaurantService.Services;

// Saves orders and keeps track of who is connected to the kitchen board.
// Registered as a singleton, so every stream shares the same instance.
public class KitchenService(IDbContextFactory<RestaurantDbContext> dbFactory)
{
    // Only one operation runs at a time. That way two people cannot make the same status
    // change, and everyone receives the events in the same order.
    private readonly SemaphoreSlim _lock = new(1, 1);
    private readonly HashSet<ChannelWriter<BoardEvent>> _clients = [];

    // Sends the active orders to the client, then keeps it updated until it disconnects.
    public async Task ConnectAsync(ChannelWriter<BoardEvent> client, CancellationToken ct)
    {
        await _lock.WaitAsync(ct);
        try
        {
            await using var db = await dbFactory.CreateDbContextAsync(ct);
            var orders = await db.Orders.AsNoTracking().Include(o => o.Items)
                .Where(o => o.Status != OrderStatus.Served && o.Status != OrderStatus.Cancelled)
                .OrderBy(o => o.Id)
                .ToListAsync(ct);

            client.TryWrite(new BoardEvent { ActiveOrders = new ActiveOrders { Orders = { orders.Select(ToMessage) } } });
            _clients.Add(client);
        }
        finally { _lock.Release(); }
    }

    public async Task DisconnectAsync(ChannelWriter<BoardEvent> client)
    {
        await _lock.WaitAsync();
        try { _clients.Remove(client); }
        finally { _lock.Release(); }
    }

    // Returns the reason if the order was rejected, or null if it was placed.
    public async Task<string?> PlaceOrderAsync(PlaceOrder request)
    {
        if (OrderRules.CheckNewOrder(request) is { } problem) return problem;

        await _lock.WaitAsync();
        try
        {
            var now = DateTime.UtcNow;
            var order = new OrderEntity
            {
                TableNumber = request.TableNumber,
                Status = OrderStatus.Pending,
                CreatedAtUtc = now,
                Items = request.Items
                    .Select(i => new OrderItemEntity { Dish = i.Dish.Trim(), Quantity = i.Quantity }).ToList(),
                History = [new StatusHistoryEntity { Status = OrderStatus.Pending, ChangedAtUtc = now }]
            };

            // EF Core sends values as SQL parameters, which prevents SQL injection.
            await using var db = await dbFactory.CreateDbContextAsync();
            db.Orders.Add(order);
            await db.SaveChangesAsync();

            SendToEveryone(new BoardEvent { OrderPlaced = ToMessage(order) });
            return null;
        }
        finally { _lock.Release(); }
    }

    // Returns the reason if the change was rejected, or null if it was saved.
    public async Task<string?> UpdateStatusAsync(UpdateStatus request)
    {
        await _lock.WaitAsync();
        try
        {
            await using var db = await dbFactory.CreateDbContextAsync();
            var order = await db.Orders.FirstOrDefaultAsync(o => o.Id == request.OrderId);
            if (order is null) return $"Order {request.OrderId} was not found.";
            if (OrderRules.CheckStatusChange(order.Status, request.Status) is { } problem) return problem;

            var now = DateTime.UtcNow;
            order.Status = request.Status;
            order.History.Add(new StatusHistoryEntity { Status = request.Status, ChangedAtUtc = now });
            await db.SaveChangesAsync(); // Saves the status and the history in one transaction.

            SendToEveryone(new BoardEvent
            {
                StatusChanged = new StatusChanged
                {
                    OrderId = order.Id, Status = order.Status, ChangedAt = ToTimestamp(now)
                }
            });
            return null;
        }
        finally { _lock.Release(); }
    }

    // Returns null if the order does not exist.
    public async Task<OrderStatusReply?> GetStatusAsync(int orderId, CancellationToken ct)
    {
        await using var db = await dbFactory.CreateDbContextAsync(ct);
        var order = await db.Orders.AsNoTracking().Include(o => o.History)
            .FirstOrDefaultAsync(o => o.Id == orderId, ct);
        if (order is null) return null;

        return new OrderStatusReply
        {
            OrderId = order.Id,
            Status = order.Status,
            History =
            {
                order.History.OrderBy(h => h.Id)
                    .Select(h => new StatusChange { Status = h.Status, ChangedAt = ToTimestamp(h.ChangedAtUtc) })
            }
        };
    }

    private void SendToEveryone(BoardEvent boardEvent)
    {
        foreach (var client in _clients) client.TryWrite(boardEvent);
    }

    private static Order ToMessage(OrderEntity order) => new()
    {
        Id = order.Id,
        TableNumber = order.TableNumber,
        Status = order.Status,
        CreatedAt = ToTimestamp(order.CreatedAtUtc),
        Items = { order.Items.Select(i => new OrderItem { Dish = i.Dish, Quantity = i.Quantity }) }
    };

    // SQLite does not store the time zone, so mark the value as UTC again.
    private static Timestamp ToTimestamp(DateTime utc) =>
        Timestamp.FromDateTime(DateTime.SpecifyKind(utc, DateTimeKind.Utc));
}
