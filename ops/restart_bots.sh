nohup /home/kalian/momentumbot/venv/bin/python -u momentum/momentum_bot.py >> logs/restart.log 2>&1 &
nohup /home/kalian/moexbot/venv/bin/python -u moexmomentumbot_sectors.py >> logs/restart.log 2>&1 &
nohup /home/kalian/moexbot/venv/bin/python /home/kalian/moexbot/hedgebot.py >> logs/restart.log 2>&1 &
nohup /home/kalian/moexbot/venv/bin/python /home/kalian/moexbot/moex_futoi_alert_multi.py >> logs/restart.log 2>&1 &
