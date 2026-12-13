"""Mapping and immutability helper functions."""

from collections.abc import Mapping

from frozendict import frozendict


def freeze_dict[K, V](mapping: Mapping[K, V]) -> frozendict[K, V]:
    """Copy a validated mapping into a shallow ``frozendict``.

    :param Mapping[K, V] mapping: Validated mapping to freeze.
    :return frozendict[K, V]: Shallow ``frozendict`` copy.
    """
    return frozendict(mapping)
