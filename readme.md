build


pyinstaller --onefile --noconsole  --name "dw_summary"  --collect-all mysql --collect-all mysql.connector  main.py

y crear al lado del ejecutable un archivo .env basado en .env.sample
