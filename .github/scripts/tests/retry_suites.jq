# A path can contain multiple suite types. Group paths by type so ya
# can use a set lookup instead of scanning one rule per suite.
[.results[] | select(.suite == true and (.type == "test" or .type == "style"))]
| group_by(.name)
| map({suite_type: .[0].name, path: (map(.path) | unique)})
| if length == 0 then error("No suites in the first test report") else . end
