.containerDefinitions |= map(
  if (.name == "admit" or .name == "worker" or .name == "browser" or (.name | startswith("fetch-")))
     and .entryPoint == ["/bin/sh", "-c"] and (.command | length) == 1 then
    (.command[0] | [capture("^i=0; while \\[ \\$i -lt 90 \\]; do (?<binary>(?:oxcrawl|crawl4rs)-worker) serve --bind (?<bind>127\\.0\\.0\\.1:[0-9]+) && exit 0; i=\\$\\(\\(i\\+1\\)\\); sleep 2; done; exit 1$")]) as $match
    | if ($match | length) == 1 then
        .command = [$supervisor, "worker-supervisor", $match[0].binary, "serve", "--bind", $match[0].bind]
        | .stopTimeout = ([.stopTimeout // 30, 60] | max)
      else . end
  else . end
)
