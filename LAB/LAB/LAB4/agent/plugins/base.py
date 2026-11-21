class BasePlugin:
    """Filter or change metrics before they are sent."""

    def initialize(self):
        """Called once, when the plugin is loaded."""

    def run(self, metrics):
        """metrics = [{"metric": "cpu", "value": 12.5}, ...]. Return the list to send."""
        return metrics

    def finalize(self):
        """Called when the plugin is removed from the config, or at stop."""
