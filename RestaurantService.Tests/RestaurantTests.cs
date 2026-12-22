using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Data.Sqlite;
using RestaurantService.Protos;
using Xunit;
using Board = Grpc.Core.AsyncDuplexStreamingCall<
    RestaurantService.Protos.BoardRequest, RestaurantService.Protos.BoardEvent>;

namespace RestaurantService.Tests;

// Starts the real service in memory with its own temporary database.
public class RestaurantApp : WebApplicationFactory<Program>
{
    private readonly string _dbPath = Path.Combine(Path.GetTempPath(), $"restaurant-test-{Guid.NewGuid()}.db");

    protected override void ConfigureWebHost(IWebHostBuilder builder) =>
        builder.UseSetting("ConnectionStrings:RestaurantDb", $"Data Source={_dbPath}");

    public Restaurant.RestaurantClient CreateGrpcClient() =>
        new(GrpcChannel.ForAddress(Server.BaseAddress,
            new GrpcChannelOptions { HttpHandler = Server.CreateHandler() }));

    protected override void Dispose(bool disposing)
    {
        base.Dispose(disposing);
        if (!disposing) return;
        SqliteConnection.ClearAllPools();
        File.Delete(_dbPath);
    }
}

public class RestaurantTests(RestaurantApp app) : IClassFixture<RestaurantApp>
{
    private readonly Restaurant.RestaurantClient _client = app.CreateGrpcClient();

    // ---------- Positive ----------

    [Fact]
    public async Task Order_goes_through_every_status_and_the_history_is_saved()
    {
        using var board = await Connect();
        var order = await PlaceOrder(board);
        Assert.Equal(OrderStatus.Pending, order.Status);

        foreach (var status in new[] { OrderStatus.Preparing, OrderStatus.Ready, OrderStatus.Served })
        {
            await Update(board, order.Id, status);
            Assert.Equal(status, (await Next(board)).StatusChanged.Status);
        }

        var reply = await _client.GetOrderStatusAsync(new GetOrderStatusRequest { OrderId = order.Id });
        Assert.Equal(OrderStatus.Served, reply.Status);
        Assert.Equal(
            new[] { OrderStatus.Pending, OrderStatus.Preparing, OrderStatus.Ready, OrderStatus.Served },
            reply.History.Select(h => h.Status));
    }

    [Fact]
    public async Task Waiter_and_kitchen_see_each_others_changes()
    {
        using var waiter = await Connect();
        using var kitchen = await Connect();

        var order = await PlaceOrder(waiter);
        var received = (await Next(kitchen)).OrderPlaced;
        Assert.Equal(order, received);
        Assert.Equal("Margherita", received.Items[0].Dish);

        await Update(kitchen, order.Id, OrderStatus.Preparing);
        Assert.Equal(order.Id, (await Next(waiter)).StatusChanged.OrderId);
    }

    [Fact]
    public async Task Pending_order_can_be_cancelled()
    {
        using var board = await Connect();
        var order = await PlaceOrder(board);
        await Update(board, order.Id, OrderStatus.Cancelled);
        Assert.Equal(OrderStatus.Cancelled, (await Next(board)).StatusChanged.Status);
    }

    [Fact]
    public async Task New_connection_receives_only_active_orders()
    {
        using var first = await Connect();
        var active = await PlaceOrder(first);
        var cancelled = await PlaceOrder(first);
        await Update(first, cancelled.Id, OrderStatus.Cancelled);
        await Next(first);

        using var second = _client.KitchenBoard();
        var ids = (await Next(second)).ActiveOrders.Orders.Select(o => o.Id).ToList();
        Assert.Contains(active.Id, ids);
        Assert.DoesNotContain(cancelled.Id, ids);
    }

    [Fact]
    public async Task Sql_injection_is_stored_as_plain_text()
    {
        const string attack = "'); DROP TABLE Orders; --";
        using var board = await Connect();
        var order = await PlaceOrder(board, dish: attack);

        Assert.Equal(attack, order.Items[0].Dish);
        await _client.GetOrderStatusAsync(new GetOrderStatusRequest { OrderId = order.Id }); // Table still exists
    }

    // ---------- Negative ----------

    [Fact]
    public async Task Status_of_unknown_order_returns_not_found()
    {
        var error = await Assert.ThrowsAsync<RpcException>(() =>
            _client.GetOrderStatusAsync(new GetOrderStatusRequest { OrderId = 999_999 }).ResponseAsync);
        Assert.Equal(StatusCode.NotFound, error.StatusCode);
    }

    [Theory]
    [InlineData(0, "Margherita", 1)]                  // Invalid table
    [InlineData(5, "", 1)]                            // No dish name
    [InlineData(5, "Margherita", 0)]                  // Invalid quantity
    [InlineData(5, "<script>alert(1)</script>", 1)]   // XSS
    public async Task Invalid_order_is_rejected(int table, string dish, int quantity)
    {
        using var board = await Connect();
        await board.RequestStream.WriteAsync(NewOrder(table, dish, quantity));
        await AssertRejected(board);
    }

    [Fact]
    public async Task Order_without_items_is_rejected()
    {
        using var board = await Connect();
        await board.RequestStream.WriteAsync(new BoardRequest { PlaceOrder = new PlaceOrder { TableNumber = 5 } });
        await AssertRejected(board);
    }

    [Fact]
    public async Task Skipping_a_status_is_rejected_and_the_stream_stays_open()
    {
        using var board = await Connect();
        var order = await PlaceOrder(board);

        await Update(board, order.Id, OrderStatus.Served);
        await AssertRejected(board);

        await Update(board, order.Id, OrderStatus.Preparing);
        Assert.Equal(OrderStatus.Preparing, (await Next(board)).StatusChanged.Status);
    }

    [Fact]
    public async Task Order_cannot_be_cancelled_after_cooking_starts()
    {
        using var board = await Connect();
        var order = await PlaceOrder(board);
        await Update(board, order.Id, OrderStatus.Preparing);
        await Next(board);

        await Update(board, order.Id, OrderStatus.Cancelled);
        await AssertRejected(board);
    }

    [Fact]
    public async Task Updating_an_unknown_order_is_rejected()
    {
        using var board = await Connect();
        await Update(board, 999_999, OrderStatus.Preparing);
        await AssertRejected(board);
    }

    [Fact]
    public async Task Empty_message_is_rejected()
    {
        using var board = await Connect();
        await board.RequestStream.WriteAsync(new BoardRequest());
        await AssertRejected(board);
    }

    [Fact]
    public async Task Only_one_of_two_simultaneous_identical_updates_succeeds()
    {
        using var first = await Connect();
        using var second = await Connect();
        var order = await PlaceOrder(first);
        await Next(second);

        await Task.WhenAll(
            Update(first, order.Id, OrderStatus.Preparing),
            Update(second, order.Id, OrderStatus.Preparing));
        await first.RequestStream.CompleteAsync();
        await second.RequestStream.CompleteAsync();

        var events = (await ReadToEnd(first)).Concat(await ReadToEnd(second));
        Assert.Single(events, e => e.EventCase == BoardEvent.EventOneofCase.Rejected);

        var reply = await _client.GetOrderStatusAsync(new GetOrderStatusRequest { OrderId = order.Id });
        Assert.Equal(2, reply.History.Count); // Pending and one Preparing
    }

    // ---------- Helpers ----------

    private async Task<Board> Connect()
    {
        var board = _client.KitchenBoard();
        Assert.Equal(BoardEvent.EventOneofCase.ActiveOrders, (await Next(board)).EventCase);
        return board;
    }

    private static BoardRequest NewOrder(int table, string dish, int quantity) => new()
    {
        PlaceOrder = new PlaceOrder
        {
            TableNumber = table, Items = { new OrderItem { Dish = dish, Quantity = quantity } }
        }
    };

    private static async Task<Order> PlaceOrder(Board board, string dish = "Margherita")
    {
        await board.RequestStream.WriteAsync(NewOrder(5, dish, 2));
        var placed = (await Next(board)).OrderPlaced;
        Assert.NotNull(placed);
        return placed;
    }

    private static Task Update(Board board, int orderId, OrderStatus status) =>
        board.RequestStream.WriteAsync(new BoardRequest
        {
            UpdateStatus = new UpdateStatus { OrderId = orderId, Status = status }
        });

    private static async Task<BoardEvent> Next(Board board)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        Assert.True(await board.ResponseStream.MoveNext(timeout.Token));
        return board.ResponseStream.Current;
    }

    private static async Task<List<BoardEvent>> ReadToEnd(Board board)
    {
        var events = new List<BoardEvent>();
        await foreach (var e in board.ResponseStream.ReadAllAsync()) events.Add(e);
        return events;
    }

    private static async Task AssertRejected(Board board) =>
        Assert.Equal(BoardEvent.EventOneofCase.Rejected, (await Next(board)).EventCase);
}
