"""Mapping and immutability helper functions."""

from collections.abc import Mapping

from frozendict import frozendict


def freeze_dict[K, V](mapping: Mapping[K, V]) -> frozendict[K, V]:
    """Copy a validated mapping into a shallow ``frozendict``.

    :param mapping: Validated mapping to freeze.
    :type mapping: Mapping[K, V]
    :return: Shallow ``frozendict`` copy.
    :rtype: frozendict[K, V]
    """
    return frozendict(mapping)
