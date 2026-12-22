using RestaurantService.Protos;

namespace RestaurantService.Services;

// The business rules. Each check returns the reason a request is rejected, or null if it is fine.
public static class OrderRules
{
    public static string? CheckNewOrder(PlaceOrder order)
    {
        if (order.TableNumber is < 1 or > 100)
            return "The table number must be between 1 and 100.";
        if (order.Items.Count is < 1 or > 50)
            return "An order must have between 1 and 50 items.";

        foreach (var item in order.Items)
        {
            if (string.IsNullOrWhiteSpace(item.Dish) || item.Dish.Length > 100)
                return "Each dish needs a name of at most 100 characters.";
            // Rejecting < and > means HTML tags can never be stored and shown to others (XSS).
            if (item.Dish.Contains('<') || item.Dish.Contains('>'))
                return "A dish name cannot contain < or >.";
            if (item.Quantity is < 1 or > 99)
                return "The quantity must be between 1 and 99.";
        }
        return null;
    }

    public static string? CheckStatusChange(OrderStatus from, OrderStatus to)
    {
        var allowed = (from, to) is
            (OrderStatus.Pending, OrderStatus.Preparing) or
            (OrderStatus.Preparing, OrderStatus.Ready) or
            (OrderStatus.Ready, OrderStatus.Served) or
            (OrderStatus.Pending, OrderStatus.Cancelled);
        return allowed ? null : $"An order cannot go from {from} to {to}.";
    }
}
