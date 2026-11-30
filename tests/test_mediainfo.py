"""Tests for BDInfo output parsing in app/mediainfo.py."""

from app.mediainfo import parse_bdinfo_playlists

# Captured from `BDInfo -l` on a real BDMV disc directory.
BDINFO_LIST_OUTPUT = """\
Please wait while we scan the disc...
#   Group  Playlist File  Length    Estimated Bytes Measured Bytes

1   1      00003.MPLS     02:30:59  42,929,620,992  904,512
2   1      00801.MPLS     02:30:59  42,929,620,992  904,512
3   1      00115.MPLS     00:00:45  213,504,000     904,512
4   1      00808.MPLS     00:00:45  213,504,000     -
5   1      00807.MPLS     00:00:05  15,316,992      -
6   2      00802.MPLS     02:01:29  53,600,882,688  12,288
7   2      00803.MPLS     02:01:29  53,600,882,688  12,288
8   3      00805.MPLS     00:17:14  2,402,537,472   -
9   4      00804.MPLS     00:12:35  1,820,405,760   -
10  5      00806.MPLS     00:02:00  299,642,880     -
11  6      00007.MPLS     00:00:22  121,688,064     7,104
12  6      00020.MPLS     00:00:22  121,688,064     7,104
13  7      00001.MPLS     00:00:10  1,634,304       -
14  8      00004.MPLS     00:00:08  4,485,120       -
15  8      00006.MPLS     00:00:08  4,485,120       -
16  9      00005.MPLS     00:00:08  1,634,304       -
17  9      00011.MPLS     00:00:08  1,634,304       -
18  10     00002.MPLS     00:00:05  4,786,176       649,344
19  10     00008.MPLS     00:00:05  4,786,176       649,344
(*) Some playlists on this disc have hidden tracks. These tracks are marked with an asterisk.
"""


def test_parse_bdinfo_playlists_keeps_bdinfo_order() -> None:
    """Playlists are returned in BDInfo's longest-first order, skipping headers and notes."""
    assert parse_bdinfo_playlists(BDINFO_LIST_OUTPUT) == [
        "00003.MPLS",
        "00801.MPLS",
        "00115.MPLS",
        "00808.MPLS",
        "00807.MPLS",
        "00802.MPLS",
        "00803.MPLS",
        "00805.MPLS",
        "00804.MPLS",
        "00806.MPLS",
        "00007.MPLS",
        "00020.MPLS",
        "00001.MPLS",
        "00004.MPLS",
        "00006.MPLS",
        "00005.MPLS",
        "00011.MPLS",
        "00002.MPLS",
        "00008.MPLS",
    ]


def test_parse_bdinfo_playlists_empty() -> None:
    """A disc without valid playlists yields no names, so callers fall back to a whole-disc scan."""
    assert parse_bdinfo_playlists("Please wait while we scan the disc...\n") == []
