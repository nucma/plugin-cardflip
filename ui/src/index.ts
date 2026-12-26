import { definePlugin } from "@halo-dev/ui-shared";
import { h, markRaw } from "vue";

const CardFlipIcon = {
  render() {
    return h(
      "svg",
      { viewBox: "0 0 24 24", width: "20", height: "20", fill: "none", stroke: "currentColor", "stroke-width": "1.8", "stroke-linecap": "round", "stroke-linejoin": "round" },
      [
        h("rect", { x: "4", y: "5", width: "16", height: "15", rx: "2.5" }),
        h("path", { d: "M4 8l8 5 8-5" }),
        h("path", { d: "M9 15l1.5 1.5L15 13" }),
      ]
    );
  },
};

export default definePlugin({
  routes: [
    {
      parentName: "Root",
      route: {
        path: "/cardflip",
        name: "CardFlipAdmin",
        component: () => import("./views/StatsView.vue"),
        meta: {
          permissions: ["plugin:cardflip:manage"],
          title: "抽卡",
          menu: {
            name: "抽卡",
            group: "content",
            icon: markRaw(CardFlipIcon),
            priority: 34,
            mobile: true,
          },
        },
      },
    },
  ],
});
