import { definePlugin } from "@tau/plugins";
import { messages } from "./i18n";
import { form } from "./form";
import { createSyncServerProvider } from "./sync";

declare const __PLUGIN_META__: { id: string; name: string; version: string };
export default definePlugin({
  ...__PLUGIN_META__,
  i18n: messages,
  create: () => ({
    activate(context) {
      context.sync.register({
        id: context.pluginId,
        name: "Tau Sync Server",
        create: config => createSyncServerProvider(config, context.fetch, context.websocket),
      });
      context.settings.register({ id: "sync", title: messages.ref("name"), target: "sync", form });
    },
  }),
});
