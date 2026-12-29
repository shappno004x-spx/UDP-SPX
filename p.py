"""
split_q.py — Split q.py into two halves at a valid Python boundary.

Usage:
    python split_q.py

Output:
    q_part1.py  (first half)
    q_part2.py  (second half)

Reassembly:
    cat q_part1.py q_part2.py > q.py
"""

import ast
import os
import sys

TARGET = "app.py"
PART1 = "app_part1.py"
PART2 = "app_part2.py"


def find_split_point(src, total_lines):
    """
    Return a line number N such that:
      - lines[0:N]   is valid Python
      - lines[N:]    is valid Python
      - N is as close to total_lines/2 as possible
    """
    tree = ast.parse(src)

    # Collect end_lineno of every top-level statement.
    # Splitting immediately after a top-level statement's last line
    # is always syntactically safe.
    boundaries = []
    for node in tree.body:
        end = getattr(node, "end_lineno", None)
        if end is not None and end > 0:
            boundaries.append(end)

    if not boundaries:
        # No top-level statements — can't split meaningfully
        return total_lines

    mid = total_lines / 2
    best = min(boundaries, key=lambda x: abs(x - mid))
    return best


def main():
    if not os.path.exists(TARGET):
        print(f"❌ {TARGET} not found in current directory")
        sys.exit(1)

    with open(TARGET, "r", encoding="utf-8") as f:
        src = f.read()

    lines = src.splitlines(keepends=True)
    total = len(lines)
    print(f"📄 {TARGET}: {total} lines, {len(src)} bytes")

    if total < 4:
        print("❌ File too short to split")
        sys.exit(1)

    # Verify the original parses
    try:
        ast.parse(src)
    except SyntaxError as e:
        print(f"❌ {TARGET} itself has a syntax error at line {e.lineno}: {e.msg}")
        print("   Fix q.py first, then re-run this splitter.")
        sys.exit(1)

    # Find the closest-to-middle safe split point
    split_at = find_split_point(src, total)
    print(f"✂️  Splitting after line {split_at} (target midpoint ≈ {total // 2})")

    # Show context around the split so you can eyeball it
    ctx_start = max(0, split_at - 3)
    ctx_end = min(total, split_at + 2)
    print("   … context around split:")
    for i in range(ctx_start, ctx_end):
        marker = "  ← split" if i == split_at - 1 else ""
        print(f"   {i+1:5d} | {lines[i].rstrip()}{marker}")

    part1 = "".join(lines[:split_at])
    part2 = "".join(lines[split_at:])

    # Validate BOTH halves parse cleanly
    for name, content in [(PART1, part1), (PART2, part2)]:
        try:
            ast.parse(content)
        except SyntaxError as e:
            print(f"❌ {name} would have a syntax error: line {e.lineno} — {e.msg}")
            sys.exit(1)

    # Write both files
    with open(PART1, "w", encoding="utf-8") as f:
        f.write(part1)
    with open(PART2, "w", encoding="utf-8") as f:
        f.write(part2)

    print()
    print(f"✅ {PART1}: {split_at} lines, {len(part1)} bytes")
    print(f"✅ {PART2}: {total - split_at} lines, {len(part2)} bytes")

    # Sanity check: reassembly must equal the original byte-for-byte
    reassembled = part1 + part2
    if reassembled != src:
        print("⚠️  WARNING: reassembly does not exactly match the original")
    else:
        print("✅ Reassembled (part1 + part2) matches the original exactly")

    print()
    print("Send both parts here. Reassembly is:")
    print(f"    cat {PART1} {PART2} > q.py")


if __name__ == "__main__":
    main()