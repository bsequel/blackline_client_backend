# List all available reports with IDs and names
python script.py --mode list

# Process all reports (default behavior)
python script.py --mode all

# Process a specific report by ID
python script.py --mode specific --report 12345

# Process a specific report by name (partial match)
python script.py --mode specific --report "Monthly Report"

# Show database statistics after processing
python script.py --stats





# =========================



# See what reports are available
python blackline_client.py --mode list

# Process a specific report by ID
python blackline_client.py --mode specific --report 123

# Process a report containing "MIS" in the name
python blackline_client.py --mode specific --report "MIS"

# Process all reports and show stats
python blackline_client.py --mode all --stats