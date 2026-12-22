using Microsoft.EntityFrameworkCore;
using RestaurantService.Protos;

namespace RestaurantService.Data;

// Each class becomes a table in the database.

public class OrderEntity
{
    public int Id { get; set; }
    public int TableNumber { get; set; }
    public OrderStatus Status { get; set; }
    public List<OrderItemEntity> Items { get; set; } = [];
}

public class OrderItemEntity
{
    public int Id { get; set; }
    public int OrderId { get; set; }
    public string Dish { get; set; } = "";
    public int Quantity { get; set; }
}

public class RestaurantDbContext(DbContextOptions<RestaurantDbContext> options) : DbContext(options)
{
    public DbSet<OrderEntity> Orders => Set<OrderEntity>();
    public DbSet<OrderItemEntity> OrderItems => Set<OrderItemEntity>();
}
