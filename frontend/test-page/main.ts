import { newQueryHandle } from '@grax/client';

const output = document.querySelector('#handle');
if (output) output.textContent = newQueryHandle();
