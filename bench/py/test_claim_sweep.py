#!/usr/bin/env python3
"""Python region boundaries must not depend on the interpreter's tokenizer."""

from __future__ import annotations

import sys
import unittest

import claim_sweep as cs


def pieces(text):
    return [(text[start:end], kind) for start, end, kind in cs._python_regions(text)]


class PythonRegions(unittest.TestCase):
    def assert_whole(self, literal, kind="string", valid_before_312=True):
        text = f"value = {literal}  # after\n"
        if valid_before_312 or sys.version_info >= (3, 12):
            compile(text, "case", "exec")
        self.assertEqual(pieces(text), [(literal, kind), ("# after", "comment")], literal)

    def test_f_string_is_one_region(self):
        for literal in (
                'f"plain"',
                'f""',
                '''f"a {x['key']} b"''',
                '''f'a {x["# not a comment"]} b\'''',
                'f"{a[b[0]] + max({1: 2})}"',
                'f"{value:>{width}.{precision}f}"',
                'f"{when:%Y-%m-%d # %H}"',
                'f"{value!r:^10}"',
                'f"{value=}"',
                '''f"a {f'b {c!s} d'} e"''',
                '''f\"\"\"a {f\'\'\'b {f"c {f'{d}'}"}\'\'\'} e\"\"\"''',
                'f"{{literal}} {{{x}}} }}{{"',
                r'rf"\d{x}\s"',
                'f"é{ü}漢"',
        ):
            self.assert_whole(literal)

    def test_multi_line_f_string(self):
        text = ('é = 1\r\nv = f\"\"\"α {é}\r\n{{β}} "q" \'\'\'\r\n{f"{é:>3}"} 漢\"\"\"\r\n'
                '# ω\r\nw = F\'\'\'\r\n{é}🙂\'\'\'')
        compile(text, "case", "exec")
        self.assertEqual(cs._python_regions(text), [
            (11, 53, "string"), (55, 58, "comment"), (64, 77, "docstring")])

    def test_comment_inside_a_field(self):
        # Only 3.12+ compiles this; earlier tokenizers still read it as one literal.
        literal = 'f\"\"\"first {x}\n  {\n  y  # inside a field\n  } last\"\"\"'
        self.assert_whole(literal, valid_before_312=False)

    def test_non_ascii_junk_does_not_swallow_a_prefix(self):
        bom = "\ufeff"
        for text, expected in (
                (bom + "# c\n", [(1, 4, "comment")]),
                (bom + '\"\"\"d\"\"\"\n', [(1, 8, "docstring")]),
                (bom + 'f\"\"\"d\"\"\"  # c\n', [(1, 9, "string"), (11, 14, "comment")]),
                (bom + 'r"x"\n', [(1, 5, "string")]),
                ("x = 1\n" + bom + "# c\n", [(7, 10, "comment")]),
                ("x = 1\n" + bom + '\"\"\"d\"\"\"\n', [(7, 14, "docstring")]),
                ("x = 1\n" + bom + 'f\"\"\"d\"\"\"\n', [(7, 15, "string")]),
                ('\xa0f"x"\n', [(1, 5, "string")]),
                ('x = \u200brb"x"\n', [(5, 10, "string")]),
        ):
            self.assertEqual(cs._python_regions(text), expected, ascii(text))

    @unittest.skipIf(sys.version_info < (3, 14), "template strings need 3.14")
    def test_template_string_is_one_region(self):
        for literal in ('t"hello {x}"', r'rt"\d {x}"', '''t"outer {f'inner {x}'}"'''):
            self.assert_whole(literal)

    def test_prefix_decides_docstring_as_for_plain_strings(self):
        for prefix, kind in (("", "docstring"), ("F", "docstring"), ("R", "docstring"),
                             ("f", "string"), ("r", "string"), ("rF", "string")):
            self.assert_whole(f'{prefix}"""a {{b}} c"""', kind)

    def test_neighbouring_tokens_stay_separate(self):
        text = '"""doc"""\nx = (f"{a}" \'b\'  # c\n     F\'{d}\')\n'
        self.assertEqual(pieces(text), [
            ('"""doc"""', "docstring"), ('f"{a}"', "string"), ("'b'", "string"),
            ("# c", "comment"), ("F'{d}'", "string")])

    def test_quote_reuse_inside_a_field(self):
        # Only 3.12+ parses this; earlier tokenizers end the literal at the inner quote.
        text = 'v = f"{x["# k"]}"\n'
        expected = [('f"{x["# k"]}"', "string")] if sys.version_info >= (3, 12) else [
            ('f"{x["', "string"), ('# k"]}"', "comment")]
        self.assertEqual(pieces(text), expected)

    @unittest.skipIf(sys.version_info < (3, 12), "earlier tokenizers read past these")
    def test_partial_regions_are_an_error(self):
        for text in (
                'x = "open\ny = 1  # c\n',
                'x = f"open\n',
                'x = f"""open\n',
                'x = f"}"\n',
                "x = (\n",
                "x = 0x\n",
                "x = 1\0\n",
                "if 1:\n\tif 2:\n        pass\n",
                "x = 1  # a\rb\n",
        ):
            with self.assertRaises(cs.SweepError, msg=repr(text)):
                cs._python_regions(text)

    def test_error_names_the_file(self):
        if sys.version_info < (3, 12):
            self.assertEqual(cs._regions("a.py", '# c\nx = """open\n'), [(0, 3, "comment")])
        else:
            with self.assertRaisesRegex(cs.SweepError, r"^a\.py: "):
                cs._regions("a.py", '# c\nx = """open\n')


if __name__ == "__main__":
    unittest.main()
