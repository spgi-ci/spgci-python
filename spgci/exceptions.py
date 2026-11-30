# Copyright 2026 S&P Global Energy (previously S&P Global Commodity Insights)

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#       http://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


class AuthError(Exception):
    """
    [401, 403] - Invalid Username, Password or Appkey
    """

    pass


class PerSecondLimitError(Exception):
    """
    [429] - Too Many Requests Per Second
    """

    pass


class DailyLimitError(Exception):
    """
    [429] - Too Many Requests Per Day
    """

    pass


class NotEntitledError(Exception):
    """
    [401, 403] - Authenticated, but not subscribed to (or unknown) requested
    curve codes/symbols. Not retryable and not a credentials problem.

    Attributes
    ----------
    unsubscribed : list[str]
        Codes the caller is not subscribed to.
    invalid : list[str]
        Codes the API does not recognise.
    metadata : dict
        The full ``metadata`` block of the API response (count, page,
        warning, ...), for callers that want to inspect it.
    """

    def __init__(self, unsubscribed=None, invalid=None, metadata=None):
        self.unsubscribed = list(unsubscribed or [])
        self.invalid = list(invalid or [])
        self.metadata = dict(metadata or {})
        parts = []
        if self.unsubscribed:
            parts.append(f"Not subscribed to: {', '.join(self.unsubscribed)}")
        if self.invalid:
            parts.append(f"Invalid: {', '.join(self.invalid)}")
        msg = "; ".join(parts) or "Not entitled"
        if self.metadata:
            msg += f" | metadata={self.metadata}"
        super().__init__(msg)
