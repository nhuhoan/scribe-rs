These configuration fixtures are copied verbatim from facebookarchive/scribe,
commit fcd294faffd1e88af1643a3a8c2359c41713f7c2, examples/.
They retain Facebook's Apache-2.0 notices. Used only to verify legacy parsing.

The bucket-updater fixture comes from test/. It contains an upstream closing-tag typo (`<bucket3>` closed as `</bucket2>`). The behavioral test fixes only that typo in memory; the fixture remains unchanged.
