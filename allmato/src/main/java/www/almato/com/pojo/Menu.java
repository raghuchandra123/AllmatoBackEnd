package www.almato.com.pojo;

import com.allmato.common.table.Item;

import java.util.ArrayList;
import java.util.List;

public class Menu {

    List<Item> menu;
    String lstKeEncrpt;
    boolean canQueryForMore;
    boolean isSuccess;
    String errorMessage;

    public Menu() {
        menu = new ArrayList<>();
        isSuccess = true;
    }

    public void addItem(Item item) {
        menu.add(item);
    }

    public boolean isCanQueryForMore() {
        return canQueryForMore;
    }

    public void setCanQueryForMore(boolean canQueryForMore) {
        this.canQueryForMore = canQueryForMore;
    }

    public String getLstKeEncrpt() {
        return lstKeEncrpt;
    }

    public void setLstKeEncrpt(String lstKeEncrpt) {
        this.lstKeEncrpt = lstKeEncrpt;
    }

    public List<Item> getMenu() {
        return menu;
    }

    public void setMenu(List<Item> menu) {
        this.menu = menu;
    }

    public boolean isSuccess() {
        return isSuccess;
    }

    public void setSuccess(boolean success) {
        isSuccess = success;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }
}
