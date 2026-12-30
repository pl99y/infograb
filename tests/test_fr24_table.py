from unittest import TestCase

from parsers.aviation_parser import parse_fr24_disruptions


class AirportTableTest(TestCase):
    def test_fr24_chart_column_and_accessible_codes(self):
        html = """<table><tr><th>Rank</th></tr><tr>
        <td>1</td><td><img src="/flags-small/united-states.svg">
        <a>San Francisco International Airport</a>
        <span>SFO</span><span>Airport IATA code</span> KSFO Airport ICAO code</td>
        <td></td><td>5.0</td><td>12</td><td>28%</td><td>28</td><td>65%</td>
        <td>86 min</td></tr></table>"""
        row, = parse_fr24_disruptions(html, "https://www.flightradar24.com/")
        self.assertEqual((row.iata, row.country, row.disruption_index), ("SFO", "United States", 5))
        self.assertEqual((row.canceled_flights, row.canceled_percent, row.delayed_flights,
                          row.delayed_percent, row.average_delay_min), (12, 28, 28, 65, 86))
