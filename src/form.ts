import type { ProviderFormDeclaration } from "@tau/plugins";
import { messages } from "./i18n";
export const form: ProviderFormDeclaration = {
  groups: [
    {
      title: messages.ref("connection"),
      fields: [
        {
          key: "url",
          label: messages.ref("url"),
          type: "url",
          summary: true,
          placeholder: "https://sync.example.com",
        },
        { key: "token", label: messages.ref("token"), type: "secret" },
        {
          key: "namespace",
          label: messages.ref("namespace"),
          type: "text",
          optional: true,
          placeholder: "default",
          description: messages.ref("namespaceHint"),
        },
      ],
    },
  ],
};
