// The sources name each other as the built package does, and the tests run them unbuilt.
import { registerHooks } from "node:module";

const src = new URL("../src/", import.meta.url).href;

registerHooks({
  resolve(specifier, context, next) {
    const own = context.parentURL?.startsWith(src) && specifier.startsWith("./");
    return next(own ? specifier.replace(/\.js$/, ".ts") : specifier, context);
  },
});
