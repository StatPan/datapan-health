# Input is go version -m -json output. CLI must report both dependencies.
def valid_module($path; $floor):
  [.Deps[]? | select(.Path == $path)] as $matches
  | ($matches | length) <= 1
    and all($matches[];
      .Replace == null
      and (.Version | type == "string" and test("^v0\\.[0-9]+\\.[0-9]+$")
        and (split(".")[1] | tonumber >= $floor)));
(.GoVersion | type == "string" and test("^go1\\.26\\.[0-9]+$")
  and (split(".")[2] | tonumber >= 12))
and valid_module("golang.org/x/net"; 62)
and valid_module("golang.org/x/text"; 41)
and (if $cli then
  ([.Deps[]? | select(.Path == "golang.org/x/net")] | length) == 1
  and ([.Deps[]? | select(.Path == "golang.org/x/text")] | length) == 1
else true end)
