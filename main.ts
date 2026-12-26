import { task, flow } from "@renderinc/sdk/workflows";
import type { TaskContext, FlowContext } from "@renderinc/sdk/workflows";

// Task: its own run, with automatic retries.
const priceItem = task(
  { name: "priceItem", retry: { maxRetries: 2, waitDurationMs: 1000, backoffScaling: 2 } },
  function priceItem(_ctx: TaskContext, item: string) {
    return { item, price: item.length * 3 };
  },
);

// Flow: each ctx call is recorded, so finished work isn't redone after a crash or sleep.
flow({ name: "orderFlow" }, async function orderFlow(ctx: FlowContext, items: string[]) {
  const order = await ctx.step("validate", () => {
    if (!items?.length) throw new Error("No items");
    return { id: `order-${Date.now()}`, items };
  });

  // Fan-out: price all items in parallel.
  const lines = await Promise.all(order.items.map((i: string) => ctx.invoke(priceItem, [i])));

  // Durable pause that doesn't hold a container.
  await ctx.sleep("10s");

  const total = await ctx.step("total", () => lines.reduce((sum, l) => sum + l.price, 0));
  return { orderId: order.id, lines, total };
});
