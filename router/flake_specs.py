"""Spec identifiers in fix job titles for both flake ledgers."""

import re

# A bare guard command ends at a title separator. Backticks preserve separators within the command.
SPEC_IN_TITLE = re.compile(
    r'(?<=`)guard:[^`\r\n]+(?=`)' +
    r'|(?<![\w./:-])guard:[^`,;()\[\]{}\r\n]+?' +
    r'(?=[ \t]*(?:[`,;()\[\]{}]|[.!?]?$)|[ \t]+and[ \t]+)' +
    r'|(?<![\w./:-])(?:' +
    r'(?:boot|check|core|e2e|formal|test|unit):[\w/-]+(?:[.:][\w/-]+)*' +
    r'|fault:\d+' +
    r'|[\w./-]+\.[cm]?[jt]sx?' +
    r')(?![\w/:-]|\.[\w./:-])'
)
